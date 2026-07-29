package redis

import (
	"time"
)

// NumDBs 每个租户的数据库数量（0-15，兼容 Redis）
const NumDBs = 16

// Stream 相关的类型定义已移到 stream.go。

// entry 是一个 key 的全部状态。
//
// 此前一个 key 分散在 4~7 张 map 里（类型表、按类型分的值表、TTL 表、
// 迭代下标表）加两条平行切片，一次 SET 覆盖要做 8~10 次 map 操作——
// pprof 显示 mapaccess 与哈希计算合计占采样约 12%，且这些操作都发生在
// 租户写锁内，直接拉长临界区。合并后一次查找拿到全部状态，
// 字段修改原地完成，不再产生额外的 map 读写。
type entry struct {
	// buf 是 TypeString 的值；其余类型置空。
	//
	// 用 []byte 而不是 string 是为了让 APPEND 能摊还 O(1)：Go 的 string 不可变，
	// 每次追加都要复制整串，反复 APPEND 同一个 key 会退化成 O(n²)——实测
	// 追加出一个 1.6MB 的串要 7.9 秒，而 Redis 是 0.27 秒。
	//
	// **安全不变式**（读路径能零拷贝地把它交出去，全靠这两条）：
	//
	//  1. buf 的前 len(buf) 个字节一经写入就不再改变。要改动已有字节的操作
	//     （SET/SETRANGE/SETBIT/INCR/BITOP/PFADD…）一律换一块新 buffer，
	//     只有 APPEND 允许在原 buffer 上向后追加。append 只写 len 之后的位置，
	//     因此更早读到的切片覆盖的那段永远是它当时看到的内容。
	//  2. 一块 buffer 只能被一个 entry 引用。COPY/RESTORE 这类会产生第二个
	//     entry 的操作必须复制——否则两个 entry 各自 append 会写到同一个
	//     下标上，互相踩掉对方的数据。
	//
	// 破坏任一条都会造成「读出来的值悄悄变了」这类最难查的 bug，
	// TestStringBufferAliasing 专门盯这两条。
	buf []byte
	obj any // 集合类容器：map[string]string / *List / map[string]struct{} / *SortedSet / *Stream

	expireAt int64  // 过期时刻 UnixNano；0 表示无 TTL
	pos      int32  // 在 order 切片中的下标（SCAN 游标与淘汰抽样用）
	lru      uint32 // 最近访问时钟（LRU 淘汰用）

	// typ 保留字符串形式而非枚举：值必然是 TypeXxx 常量之一（interned），
	// 相等比较走指针快路径，而 TYPE 命令、持久化、30 处调用点无需转换。
	typ string
}

// RedisDB 单个逻辑数据库（keyspace）
type RedisDB struct {
	tenant *TenantStore
	index  int // 所属逻辑库编号 0-15

	// entries 是唯一的 keyspace 存储；order 与之配套，保存 key 的迭代顺序
	//（游标即下标），entry.pos 是反向索引，删除靠尾元素填洞保持 O(1)。
	entries map[string]*entry
	order   []string

	// ttlKeys 是带 TTL 条目的索引，仅供后台过期回收器抽样使用——
	// 没有它，低 TTL 密度的 keyspace 每轮抽样都要 O(N) 扫过全部条目。
	// 只在 TTL 状态转换时维护（Redis 的独立 expires 字典同理）。
	ttlKeys map[string]struct{}
}

// newRedisDB 创建新的逻辑数据库
func newRedisDB(tenant *TenantStore, index int) *RedisDB {
	return &RedisDB{
		tenant:  tenant,
		index:   index,
		entries: make(map[string]*entry),
		ttlKeys: make(map[string]struct{}),
	}
}

// 按类型取值的辅助方法。返回 ok=false 表示 key 不存在或类型不符——
// 与旧的「按类型分表直接索引」语义一致，调用方无需改判断逻辑。
// 调用方必须已持有 tenant 锁。

// stringVal 返回值的**副本**。需要长期持有、放进结果集合、或存进另一个 entry
// 的场合用它——拿走的是一份独立的字符串，不受后续 APPEND 影响。
func (db *RedisDB) stringVal(key string) (string, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeString {
		return string(e.buf), true
	}
	return "", false
}

// stringBytes 返回底层切片本身，不复制。
//
// 只能用于「读完立刻用掉」的场合：写回连接（redcon 会同步拷进写缓冲）、
// 扫描计数、按下标取字节。**不要把返回值存起来**，也不要拿它去构造另一个
// entry 的值——见 entry.buf 上的不变式第 2 条。
// 大值上这个零拷贝很关键：BITCOUNT 扫一个 512MB 的位图不该先复制一遍。
func (db *RedisDB) stringBytes(key string) ([]byte, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeString {
		return e.buf, true
	}
	return nil, false
}

func (db *RedisDB) hashVal(key string) (map[string]string, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeHash {
		return e.obj.(map[string]string), true
	}
	return nil, false
}

func (db *RedisDB) listVal(key string) (*List, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeList {
		return e.obj.(*List), true
	}
	return nil, false
}

func (db *RedisDB) setVal(key string) (map[string]struct{}, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeSet {
		return e.obj.(map[string]struct{}), true
	}
	return nil, false
}

func (db *RedisDB) zsetVal(key string) (*SortedSet, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeZSet {
		return e.obj.(*SortedSet), true
	}
	return nil, false
}

func (db *RedisDB) streamVal(key string) (*Stream, bool) {
	if e, ok := db.entries[key]; ok && e.typ == TypeStream {
		return e.obj.(*Stream), true
	}
	return nil, false
}

// KeyExists 检查 key 是否存在
func (db *RedisDB) KeyExists(key string) bool {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	_, ok := db.entries[key]
	return ok
}

// DeleteKey 删除 key
func (db *RedisDB) DeleteKey(key string) bool {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	return db.deleteKeyUnsafe(key)
}

// keyExpiredNowUnsafe 惰性版过期检查：先查条目，有 TTL 才取当前时间。
// 绝大多数 key 没有 TTL，这让热路径免掉一次 time.Now。
// 调用方必须已持有 tenant 锁。
func (db *RedisDB) keyExpiredNowUnsafe(key string) bool {
	e, ok := db.entries[key]
	return ok && e.expireAt != 0 && time.Now().UnixNano() > e.expireAt
}

// isKeyExpiredUnsafe 检查键是否过期，调用方必须已持有 tenant 锁。
// 批量遍历场景用它共享一次取时；单 key 场景请用 keyExpiredNowUnsafe。
func (db *RedisDB) isKeyExpiredUnsafe(key string, nowNano int64) bool {
	e, ok := db.entries[key]
	return ok && e.expireAt != 0 && nowNano > e.expireAt
}

// estimateEntryMemoryUnsafe 估算一个条目的完整内存占用，
// 包含 key 自身的固定成本、值的成本，以及 TTL 记录的成本。
// 它是删除时的退款依据，必须与各命令的增量计量同口径，否则账面会漂移。
// 调用方必须已持有 tenant 锁。
func (db *RedisDB) estimateEntryMemoryUnsafe(key string, e *entry) int64 {
	size := keyBaseSize(key)
	if e.expireAt != 0 {
		size += ttlOverheadBytes
	}

	switch e.typ {
	case TypeString:
		size += stringBufSize(e.buf)
	case TypeHash:
		size += hashTotalSize(e.obj.(map[string]string))
	case TypeList:
		size += listTotalSize(e.obj.(*List))
	case TypeSet:
		size += setTotalSize(e.obj.(map[string]struct{}))
	case TypeZSet:
		size += zsetTotalSize(e.obj.(*SortedSet))
	case TypeStream:
		size += streamTotalSize(e.obj.(*Stream))
	}
	return size
}

// estimateKeyMemoryUnsafe 按 key 估算内存占用；key 不存在返回 0。
// 调用方必须已持有 tenant 锁。
func (db *RedisDB) estimateKeyMemoryUnsafe(key string) int64 {
	e, ok := db.entries[key]
	if !ok {
		return 0
	}
	return db.estimateEntryMemoryUnsafe(key, e)
}

// deleteKeyUnsafe 删除 key，调用方必须已持有 tenant 写锁
func (db *RedisDB) deleteKeyUnsafe(key string) bool {
	e, ok := db.entries[key]
	if !ok {
		return false
	}
	freedBytes := db.estimateEntryMemoryUnsafe(key, e)
	delete(db.entries, key)
	if e.expireAt != 0 {
		delete(db.ttlKeys, key)
	}
	db.unlinkKeyOrderUnsafe(e)
	db.tenant.usedBytes -= freedBytes
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
	return true
}

// GetKeyCount 获取当前 db 的 key 数量
func (db *RedisDB) GetKeyCount() int {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	return len(db.entries)
}

// cleanExpiredKeysUnsafe 清理当前 db 的过期键，调用方需未持锁
func (db *RedisDB) cleanExpiredKeysUnsafe() {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	now := time.Now().UnixNano()
	for key, e := range db.entries {
		if e.expireAt != 0 && now > e.expireAt {
			db.deleteKeyUnsafe(key)
		}
	}
}

// ── 持久化访问器 ─────────────────────────────────────────────────
//
// RDB 代码仍按「按类型分表」的旧格式工作，这里在边界上做合成与还原，
// 让存储层重构完全不触碰持久化实现。合成在 Dump 时各做一次分配，
// 快照本来就是低频重操作，这点开销无关紧要。
// 调用方需持有 tenant 锁。

func (db *RedisDB) GetKeys() map[string]string {
	m := make(map[string]string, len(db.entries))
	for k, e := range db.entries {
		m[k] = e.typ
	}
	return m
}

func (db *RedisDB) GetStringKeys() map[string]string {
	m := make(map[string]string)
	for k, e := range db.entries {
		if e.typ == TypeString {
			m[k] = string(e.buf)
		}
	}
	return m
}

func (db *RedisDB) GetHashKeys() map[string]map[string]string {
	m := make(map[string]map[string]string)
	for k, e := range db.entries {
		if e.typ == TypeHash {
			m[k] = e.obj.(map[string]string)
		}
	}
	return m
}

func (db *RedisDB) GetListKeys() map[string]*List {
	m := make(map[string]*List)
	for k, e := range db.entries {
		if e.typ == TypeList {
			m[k] = e.obj.(*List)
		}
	}
	return m
}

func (db *RedisDB) GetSetKeys() map[string]map[string]struct{} {
	m := make(map[string]map[string]struct{})
	for k, e := range db.entries {
		if e.typ == TypeSet {
			m[k] = e.obj.(map[string]struct{})
		}
	}
	return m
}

func (db *RedisDB) GetSortedsetKeys() map[string]*SortedSet {
	m := make(map[string]*SortedSet)
	for k, e := range db.entries {
		if e.typ == TypeZSet {
			m[k] = e.obj.(*SortedSet)
		}
	}
	return m
}

func (db *RedisDB) GetStreamKeys() map[string]*Stream {
	m := make(map[string]*Stream)
	for k, e := range db.entries {
		if e.typ == TypeStream {
			m[k] = e.obj.(*Stream)
		}
	}
	return m
}

func (db *RedisDB) GetTTL() map[string]time.Time {
	m := make(map[string]time.Time)
	for k, e := range db.entries {
		if e.expireAt != 0 {
			m[k] = time.Unix(0, e.expireAt)
		}
	}
	return m
}

// SetKeys 按类型表重建整个 keyspace（持久化恢复的第一步，必须先于各值
// 访问器调用——它创建全部条目，后续 Set* 只负责把值挂上去）。
func (db *RedisDB) SetKeys(keys map[string]string) {
	db.entries = make(map[string]*entry, len(keys))
	db.order = make([]string, 0, len(keys))
	db.ttlKeys = make(map[string]struct{})
	now := currentLRUClock()
	for k, typ := range keys {
		db.entries[k] = &entry{typ: typ, pos: int32(len(db.order)), lru: now}
		db.order = append(db.order, k)
	}
}

// attachLoaded 把恢复出来的值挂到已有条目上；条目缺失说明快照的类型表
// 与值表不一致，静默跳过（与旧实现对不一致快照的容忍度一致）。
func (db *RedisDB) attachLoaded(key, typ string, set func(e *entry)) {
	if e, ok := db.entries[key]; ok && e.typ == typ {
		set(e)
	}
}

func (db *RedisDB) SetStringKeys(m map[string]string) {
	for k, v := range m {
		db.attachLoaded(k, TypeString, func(e *entry) { e.buf = exactBytes(v) })
	}
}

func (db *RedisDB) SetHashKeys(m map[string]map[string]string) {
	for k, v := range m {
		db.attachLoaded(k, TypeHash, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetListKeys(m map[string]*List) {
	for k, v := range m {
		db.attachLoaded(k, TypeList, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetSetKeys(m map[string]map[string]struct{}) {
	for k, v := range m {
		db.attachLoaded(k, TypeSet, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetSortedsetKeys(m map[string]*SortedSet) {
	for k, v := range m {
		db.attachLoaded(k, TypeZSet, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetStreamKeys(m map[string]*Stream) {
	for k, v := range m {
		db.attachLoaded(k, TypeStream, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetTTL(m map[string]time.Time) {
	for k, at := range m {
		if e, ok := db.entries[k]; ok {
			e.expireAt = at.UnixNano()
			db.ttlKeys[k] = struct{}{}
		}
	}
}
