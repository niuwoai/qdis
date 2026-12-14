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
	//  2. 有剩余容量的可增长 buffer 只能被一个 entry 引用。通过 SET 写入的
	//     小值若 cap==len，则允许多个 entry 共享这块只读初始值；第一次 APPEND
	//     必然重新分配并脱离共享 backing。COPY/RESTORE 仍复制，避免把未来新增
	//     的非 append 写路径建立在隐含共享规则上。
	//
	// 破坏任一条都会造成「读出来的值悄悄变了」这类最难查的 bug，
	// TestStringBufferAliasing 专门盯这两条。
	buf []byte
	obj any // 集合类容器：*hashIndex / *List / *setIndex / *SortedSet / *Stream

	// meta 把 order 下标、值类型与 TTL 标志压在一个 uint32 内：
	//   bits  0..27: order 下标（单 DB 最多约 2.68 亿 key）
	//   bits 28..30: valueType
	//   bit       31: 是否存在 TTL
	//
	// 过期时刻本身放在 ttlKeys 的 value 中；这张索引本来就只为 TTL key
	// 存在。这样默认 key 不再为永远为零的 expireAt 支付 8 字节，entry 从
	// 64B 降到 48B，同时保留完整的 32 位 LRU 时钟和类型安全的 obj。
	meta uint32
	lru  uint32 // 最近访问时钟（LRU 淘汰与 OBJECT IDLETIME 用）
}

const (
	entryPositionBits = 28
	entryPositionMask = uint32(1<<entryPositionBits - 1)
	entryTypeShift    = entryPositionBits
	entryTypeMask     = uint32(0x7 << entryTypeShift)
	entryHasTTLMask   = uint32(1 << 31)
)

func newEntry(position int, typ valueType, lru uint32) *entry {
	e := &entry{lru: lru}
	e.setPosition(position)
	e.setType(typ)
	return e
}

func (e *entry) position() int {
	return int(e.meta & entryPositionMask)
}

func (e *entry) setPosition(position int) {
	if position < 0 || uint64(position) > uint64(entryPositionMask) {
		panic("redis: per-DB key count exceeds compact entry position limit")
	}
	e.meta = e.meta&^entryPositionMask | uint32(position)
}

func (e *entry) valueType() valueType {
	return valueType((e.meta & entryTypeMask) >> entryTypeShift)
}

func (e *entry) setType(typ valueType) {
	if typ > valueType(entryTypeMask>>entryTypeShift) {
		panic("redis: invalid compact entry value type")
	}
	e.meta = e.meta&^entryTypeMask | uint32(typ)<<entryTypeShift
}

func (e *entry) hasTTL() bool {
	return e.meta&entryHasTTLMask != 0
}

func (e *entry) setHasTTL(hasTTL bool) {
	if hasTTL {
		e.meta |= entryHasTTLMask
		return
	}
	e.meta &^= entryHasTTLMask
}

// RedisDB 单个逻辑数据库（keyspace）
type RedisDB struct {
	tenant *TenantStore
	index  int // 所属逻辑库编号 0-15

	// entries 是唯一的 keyspace 存储；order 与之配套，保存 key backing 的
	// 指针，orderKeyLens 保存常见短 key 的长度。相比 []string 的 16 B/槽，
	// 两条紧凑切片合计约 9 B/key；长度超过 254 B 才进入稀疏 side map。
	// entry.position() 是反向索引，删除靠尾元素填洞保持 O(1)。
	entries map[string]*entry
	order   []*byte

	orderKeyLens     []uint8
	longOrderKeyLens map[int]int

	// ttlKeys 保存带 TTL 条目的绝对过期时刻（UnixNano），并供后台过期
	// 回收器抽样使用——
	// 没有它，低 TTL 密度的 keyspace 每轮抽样都要 O(N) 扫过全部条目。
	// 只在 TTL 状态转换时维护（Redis 的独立 expires 字典同理）。
	ttlKeys map[string]int64

	// tinyValues 对高重复的小字符串值做有界 canonicalization。缓存里的字符串
	// 只通过 cap==len 的只读切片交给 entry；APPEND 第一次写时必然 copy-on-write。
	// 它按逻辑库隔离且有硬上限，不会跨租户共享或无界保留用户数据。
	tinyValues map[string]string
}

// newRedisDB 创建新的逻辑数据库
func newRedisDB(tenant *TenantStore, index int) *RedisDB {
	return &RedisDB{
		tenant:  tenant,
		index:   index,
		entries: make(map[string]*entry),
		ttlKeys: make(map[string]int64),
	}
}

// 按类型取值的辅助方法。调用方必须已持有 tenant 锁。
// 字符串返回 ok=false 时还要检查 StorageError，区分键不存在、类型不符和磁盘故障。

// stringVal 返回值的**副本**。需要长期持有、放进结果集合、或存进另一个 entry
// 的场合用它——拿走的是一份独立的字符串，不受后续 APPEND 影响。
func (db *RedisDB) stringVal(key string) (string, bool) {
	value, ok := db.stringBytes(key)
	return string(value), ok
}

// stringBytes 返回底层切片本身，不复制。
//
// 只能用于「读完立刻用掉」的场合：写回连接（redcon 会同步拷进写缓冲）、
// 扫描计数、按下标取字节。**不要把返回值存起来**，也不要拿它去构造另一个
// entry 的值——见 entry.buf 上的不变式第 2 条。
// 大值上这个零拷贝很关键：BITCOUNT 扫一个 512MB 的位图不该先复制一遍。
func (db *RedisDB) stringBytes(key string) ([]byte, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeString {
		if db.tenant.storageMode == StorageModeDiskKV {
			return db.tenant.diskKV.getIndexed(db.index, key)
		}
		return e.buf, true
	}
	return nil, false
}

func (db *RedisDB) hashVal(key string) (map[string]string, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeHash {
		return e.hashIndex().dict, true
	}
	return nil, false
}

func (db *RedisDB) listVal(key string) (*List, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeList {
		return e.obj.(*List), true
	}
	return nil, false
}

func (db *RedisDB) setVal(key string) (map[string]struct{}, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeSet {
		return e.setIndex().dict, true
	}
	return nil, false
}

func (db *RedisDB) zsetVal(key string) (*SortedSet, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeZSet {
		return e.obj.(*SortedSet), true
	}
	return nil, false
}

func (db *RedisDB) streamVal(key string) (*Stream, bool) {
	if e, ok := db.entries[key]; ok && e.valueType() == TypeStream {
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
	if !ok || !e.hasTTL() {
		return false
	}
	return db.tenant.commandTime().UnixNano() >= db.ttlKeys[key]
}

// isKeyExpiredUnsafe 检查键是否过期，调用方必须已持有 tenant 锁。
// 批量遍历场景用它共享一次取时；单 key 场景请用 keyExpiredNowUnsafe。
func (db *RedisDB) isKeyExpiredUnsafe(key string, nowNano int64) bool {
	e, ok := db.entries[key]
	return ok && e.hasTTL() && nowNano >= db.ttlKeys[key]
}

// estimateEntryMemoryUnsafe 估算一个条目的完整内存占用，
// 包含 key 自身的固定成本、值的成本，以及 TTL 记录的成本。
// 它是删除时的退款依据，必须与各命令的增量计量同口径，否则账面会漂移。
// 调用方必须已持有 tenant 锁。
func (db *RedisDB) estimateEntryMemoryUnsafe(key string, e *entry) int64 {
	size := keyBaseSize(key)
	if e.hasTTL() {
		size += ttlOverheadBytes
	}

	switch e.valueType() {
	case TypeString:
		if db.tenant.storageMode == StorageModeMemory {
			size += stringBufSize(e.buf)
		}
	case TypeHash:
		size += hashTotalSize(e.hashIndex().dict)
	case TypeList:
		size += listTotalSize(e.obj.(*List))
	case TypeSet:
		size += setTotalSize(e.setIndex().dict)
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
	if db.tenant.StorageError() != nil {
		return false
	}
	if e.valueType() == TypeString && db.tenant.storageMode == StorageModeDiskKV {
		if err := db.tenant.diskKV.delete(db.index, key); err != nil {
			return false
		}
	}
	db.removeEntryUnsafe(key, e)
	return true
}

// removeEntryUnsafe 只更新内存索引与账目。磁盘操作须已提交，不能再次删除刚写入的值。
func (db *RedisDB) removeEntryUnsafe(key string, e *entry) {
	if e.valueType() == TypeStream {
		db.signalStream(key)
	}
	freedBytes := db.estimateEntryMemoryUnsafe(key, e)
	delete(db.entries, key)
	if e.hasTTL() {
		delete(db.ttlKeys, key)
	}
	db.unlinkKeyOrderUnsafe(e)
	db.tenant.usedBytes -= freedBytes
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
}

// GetKeyCount 获取当前 db 的 key 数量
func (db *RedisDB) GetKeyCount() int {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	return len(db.entries)
}

// FinishRecovery 仅在主库启动或升主时、历史全部应用后调用。折叠和从库
// 追赶过程中仍可能收到早于过期时间的 PERSIST，不能提前按墙钟清理。
func (tm *TenantManager) FinishRecovery() error {
	now := time.Now().UnixNano()
	for _, tenant := range *tm.tenantIndex.Load() {
		tenant.mu.Lock()
		for _, db := range tenant.dbs {
			for key, expireAt := range db.ttlKeys {
				if now >= expireAt && db.deleteKeyUnsafe(key) {
					tenant.watch.touch(db.index, []string{key})
				}
			}
		}
		tenant.mu.Unlock()
		if err := tenant.StorageError(); err != nil {
			return err
		}
	}
	return nil
}

// ── 持久化访问器 ─────────────────────────────────────────────────
//
// RDB 的加载格式仍按「按类型分表」工作，这里在边界上做合成与还原；
// Dump 则通过 VisitForPersistence 逐条访问并流式编码，避免完整物化。
// 调用方需持有 tenant 锁。

func (db *RedisDB) GetKeys() map[string]string {
	m := make(map[string]string, len(db.entries))
	for k, e := range db.entries {
		m[k] = e.valueType().String()
	}
	return m
}

func (db *RedisDB) GetStringKeys() map[string]string {
	m := make(map[string]string)
	for k, e := range db.entries {
		if e.valueType() == TypeString {
			value, ok := db.stringVal(k)
			if !ok {
				return nil
			}
			m[k] = value
		}
	}
	return m
}

func (db *RedisDB) GetHashKeys() map[string]map[string]string {
	m := make(map[string]map[string]string)
	for k, e := range db.entries {
		if e.valueType() == TypeHash {
			m[k] = e.hashIndex().dict
		}
	}
	return m
}

func (db *RedisDB) GetListKeys() map[string]*List {
	m := make(map[string]*List)
	for k, e := range db.entries {
		if e.valueType() == TypeList {
			m[k] = e.obj.(*List)
		}
	}
	return m
}

func (db *RedisDB) GetSetKeys() map[string]map[string]struct{} {
	m := make(map[string]map[string]struct{})
	for k, e := range db.entries {
		if e.valueType() == TypeSet {
			m[k] = e.setIndex().dict
		}
	}
	return m
}

func (db *RedisDB) GetSortedsetKeys() map[string]*SortedSet {
	m := make(map[string]*SortedSet)
	for k, e := range db.entries {
		if e.valueType() == TypeZSet {
			m[k] = e.obj.(*SortedSet)
		}
	}
	return m
}

func (db *RedisDB) GetStreamKeys() map[string]*Stream {
	m := make(map[string]*Stream)
	for k, e := range db.entries {
		if e.valueType() == TypeStream {
			m[k] = e.obj.(*Stream)
		}
	}
	return m
}

func (db *RedisDB) GetTTL() map[string]time.Time {
	m := make(map[string]time.Time, len(db.ttlKeys))
	for key, expireAt := range db.ttlKeys {
		m[key] = time.Unix(0, expireAt)
	}
	return m
}

// PersistenceEntry 是流式快照访问器暴露的只读条目视图。
//
// VisitForPersistence 的调用方必须在回调返回前复制 Hash/List/Set/ZSet/Stream
// 这类可变容器；StringBytes 遵守 entry.buf 的不可变前缀约定，可以由快照在
// 释放租户读锁后继续引用。这样 RDB 不必再把大字符串 keyspace 深拷贝一遍。
type PersistenceEntry struct {
	Key              string
	Type             string
	StringBytes      []byte
	Hash             map[string]string
	List             *List
	Set              map[string]struct{}
	ZSet             *SortedSet
	Stream           *Stream
	ExpireAtUnixNano int64
}

// VisitForPersistence 在已持有租户锁的前提下遍历数据库。
//
// 它只负责暴露 entry 的当前视图，不分配按类型的临时 map。可变容器只在回调
// 期间有效；StringBytes 的生命周期见 PersistenceEntry 注释。
// 磁盘故障时停止遍历，调用方应丢弃本次快照。
func (db *RedisDB) VisitForPersistence(visit func(PersistenceEntry)) error {
	if err := db.tenant.StorageError(); err != nil {
		return err
	}
	for key, e := range db.entries {
		expireAt := int64(0)
		if e.hasTTL() {
			expireAt = db.ttlKeys[key]
		}
		item := PersistenceEntry{
			Key:              key,
			Type:             e.valueType().String(),
			ExpireAtUnixNano: expireAt,
		}
		switch e.valueType() {
		case TypeString:
			value, ok := db.stringBytes(key)
			if !ok {
				return db.tenant.StorageError()
			}
			item.StringBytes = value
		case TypeHash:
			item.Hash = e.hashIndex().dict
		case TypeList:
			item.List = e.obj.(*List)
		case TypeSet:
			item.Set = e.setIndex().dict
		case TypeZSet:
			item.ZSet = e.obj.(*SortedSet)
		case TypeStream:
			item.Stream = e.obj.(*Stream)
		}
		visit(item)
	}
	return db.tenant.StorageError()
}

// ResetForPersistence 清空当前逻辑库，并按预期 key 数预分配最终 keyspace。
//
// 仅供持久化恢复使用，调用方必须持有 tenant 写锁。与旧的 SetKeys 不同，
// 它不要求先物化一张 key->type 临时表；流式解码器可以随后逐条调用
// LoadEntryForPersistence，把峰值临时内存限制在当前一条记录内。
func (db *RedisDB) ResetForPersistence(expectedKeys int) error {
	if db.tenant.storageMode == StorageModeDiskKV {
		if err := db.tenant.diskKV.clearDB(db.index); err != nil {
			return err
		}
	}
	for key, e := range db.entries {
		db.tenant.usedBytes -= db.estimateEntryMemoryUnsafe(key, e)
	}
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
	if expectedKeys < 0 {
		expectedKeys = 0
	}
	db.entries = make(map[string]*entry, expectedKeys)
	db.order = make([]*byte, 0, expectedKeys)
	db.orderKeyLens = make([]uint8, 0, expectedKeys)
	db.longOrderKeyLens = nil
	db.ttlKeys = make(map[string]int64)
	db.tinyValues = nil
	return nil
}

// LoadEntryForPersistence 把一条已经解码的记录直接挂入最终 keyspace。
//
// StringBytes 的所有权会移交给数据库，调用方不得再修改；集合对象同理。
// 返回 false 表示类型无效、值缺失或 key 重复。调用方必须持有 tenant 写锁。
func (db *RedisDB) LoadEntryForPersistence(item PersistenceEntry) bool {
	if _, exists := db.entries[item.Key]; exists || db.tenant.StorageError() != nil {
		return false
	}
	typ := parseValueType(item.Type)
	if typ == typeNone {
		return false
	}

	e := newEntry(len(db.order), typ, currentLRUClock())
	switch typ {
	case TypeString:
		if db.tenant.storageMode == StorageModeDiskKV {
			if err := db.tenant.diskKV.set(db.index, item.Key, item.StringBytes); err != nil {
				return false
			}
		} else {
			e.buf = db.canonicalTinyBytesUnsafe(item.StringBytes)
		}
	case TypeHash:
		if item.Hash == nil {
			return false
		}
		e.setObject(item.Hash)
	case TypeList:
		if item.List == nil {
			return false
		}
		e.obj = item.List
	case TypeSet:
		if item.Set == nil {
			return false
		}
		e.setObject(item.Set)
	case TypeZSet:
		if item.ZSet == nil {
			return false
		}
		e.obj = item.ZSet
	case TypeStream:
		if item.Stream == nil {
			return false
		}
		e.obj = item.Stream
	}
	if item.ExpireAtUnixNano > 0 {
		e.setHasTTL(true)
		db.ttlKeys[item.Key] = item.ExpireAtUnixNano
	}
	db.entries[item.Key] = e
	db.appendOrderKeyUnsafe(item.Key)
	db.tenant.usedBytes += db.estimateEntryMemoryUnsafe(item.Key, e)
	return true
}

// SetTTLForPersistence 为已经恢复的 key 补挂绝对过期时刻。
//
// 旧 JSON 快照把 TTL 与值分开存放，流式解析时需要在值加载后再设置 TTL。
// 返回 false 表示 key 不存在。调用方必须持有 tenant 写锁。
func (db *RedisDB) SetTTLForPersistence(key string, expireAtUnixNano int64) bool {
	e, exists := db.entries[key]
	if !exists {
		return false
	}
	if !e.hasTTL() {
		e.setHasTTL(true)
		db.tenant.usedBytes += ttlOverheadBytes
	}
	db.ttlKeys[key] = expireAtUnixNano
	return true
}

// SetKeys 按类型表重建整个 keyspace（持久化恢复的第一步，必须先于各值
// 访问器调用——它创建全部条目，后续 Set* 只负责把值挂上去）。
func (db *RedisDB) SetKeys(keys map[string]string) {
	db.entries = make(map[string]*entry, len(keys))
	db.order = make([]*byte, 0, len(keys))
	db.orderKeyLens = make([]uint8, 0, len(keys))
	db.longOrderKeyLens = nil
	db.ttlKeys = make(map[string]int64)
	db.tinyValues = nil
	now := currentLRUClock()
	for k, typ := range keys {
		db.entries[k] = newEntry(len(db.order), parseValueType(typ), now)
		db.appendOrderKeyUnsafe(k)
	}
}

// attachLoaded 把恢复出来的值挂到已有条目上；条目缺失说明快照的类型表
// 与值表不一致，静默跳过（与旧实现对不一致快照的容忍度一致）。
func (db *RedisDB) attachLoaded(key string, typ valueType, set func(e *entry)) {
	if e, ok := db.entries[key]; ok && e.valueType() == typ {
		set(e)
	}
}

func (db *RedisDB) SetStringKeys(m map[string]string) error {
	if db.tenant.storageMode == StorageModeDiskKV {
		values := make(map[string]string, len(m))
		for key, value := range m {
			db.attachLoaded(key, TypeString, func(*entry) { values[key] = value })
		}
		return db.tenant.diskKV.setMany(db.index, values)
	}
	for k, v := range m {
		db.attachLoaded(k, TypeString, func(e *entry) {
			e.buf = exactBytes(db.canonicalTinyValueUnsafe(v))
		})
	}
	return nil
}

func (db *RedisDB) SetHashKeys(m map[string]map[string]string) {
	for k, v := range m {
		db.attachLoaded(k, TypeHash, func(e *entry) { e.setObject(v) })
	}
}

func (db *RedisDB) SetListKeys(m map[string]*List) {
	for k, v := range m {
		db.attachLoaded(k, TypeList, func(e *entry) { e.obj = v })
	}
}

func (db *RedisDB) SetSetKeys(m map[string]map[string]struct{}) {
	for k, v := range m {
		db.attachLoaded(k, TypeSet, func(e *entry) { e.setObject(v) })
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
			e.setHasTTL(true)
			db.ttlKeys[k] = at.UnixNano()
		}
	}
}
