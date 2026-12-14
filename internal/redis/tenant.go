package redis

import (
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"qlite-redis/internal/logger"
)

// TenantStore 表示一个租户的 Redis 数据存储（含 16 个逻辑数据库 0-15）
type TenantStore struct {
	requests requestCounters
	mu       sync.RWMutex

	dbs [NumDBs]*RedisDB // 16 个逻辑数据库

	// 多租户扩展
	InstanceID string
	Password   string
	// usedBytes 由 ts.mu 写锁保护，读取走 GetUsedBytes。
	//
	// 约定：不要再为它添加「内部自行加锁」的辅助方法（历史上有过
	// AddMemory / SubMemory / CheckMemory 三个，均已删除）。
	// 所有命令处理器都是在已持有 ts.mu 写锁的情况下直接读写这个字段，
	// 而 Go 的 RWMutex 不可重入——这类方法一旦按其注释暗示的方式
	// （「写操作前调用」）在处理器内使用，就是立刻自死锁。
	// 写入依赖已有对象时用 hasRoomExceptUnsafe，在配额检查期间保护相关键。
	usedBytes int64

	// 配额与限流计数均为原子量：它们在每条命令的最前面被读写，
	// 一旦挂到 ts.mu 上，只读命令也会退化成互斥执行。
	config      atomic.Pointer[TenantConfig]
	evictedKeys atomic.Int64
	qps         rateCounter
	tps         rateCounter

	CreatedAt time.Time

	// txMu 是事务屏障：普通命令持读锁，EXEC 持写锁（锁全部分片），
	// 从而保证事务内的命令之间不会插入其他连接的命令。
	txMu txBarrier

	// 回放独占事务屏障；时钟只影响本租户，不改变其他租户的在线时间。
	replayAt atomic.Int64
	// 从库只能回收已经越过主库应用时间的键，避免延迟到达的 PERSIST 失去源值。
	appliedAt atomic.Int64
	// journal 仅由持有 aofMu 的请求使用。EXEC、脚本及其淘汰共用一次提交。
	journal writeJournal

	// watch 维护 WATCH 的反向索引
	watch watchRegistry

	// blocking 维护 BLPOP 等阻塞命令的等待队列
	blocking blockingRegistry

	// scripts 是 EVAL/EVALSHA 的脚本缓存。按租户隔离：一个租户的
	// SCRIPT FLUSH 不该清掉别人的缓存，EVALSHA 也不该命中别人加载的脚本。
	scripts *scriptCache

	// expiredKeys 是累计因 TTL 到期被回收的 key 数。与 evictedKeys 分开统计：
	// 过期是业务预期内的，淘汰是配额不足的信号，混在一起会掩盖真正的问题。
	expiredKeys atomic.Int64

	// 仅在持有 AOF 顺序锁期间收集淘汰记录，两个字段均由 ts.mu 保护。
	// 释放数据锁后、追加本命令前再写入显式 DEL，避免与快照反向加锁。
	collectEvictions bool
	pendingEvictions []evictedKey

	// aofMu 串行化本租户「执行命令 + 追加 AOF」，保证落盘顺序与内存变更顺序
	// 一致。按租户而非全局加锁：重放按 instanceID 分派，租户之间的相对顺序
	// 不影响任何一个租户的最终状态。
	aofMu       tenantAOFBarrier
	storageMode StorageMode
	diskKV      *tenantDiskKV
	diskKVBase  string
}

// NewTenantStore 创建新的租户存储
func NewTenantStore(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) *TenantStore {
	return newTenantStore(instanceID, password, memoryLimit, qpsLimit, tpsLimit, diskKVBasePath)
}

func newTenantStore(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int, diskBasePath string) *TenantStore {
	// TenantStore 也可在包外单独构造；同步一次限流时钟，避免没有 manager
	// collector 的短生命周期用法从零秒窗口起步。
	startRateClock()
	ts := &TenantStore{
		InstanceID:  instanceID,
		Password:    password,
		CreatedAt:   time.Now(),
		scripts:     newScriptCache(),
		storageMode: StorageModeMemory,
		diskKVBase:  diskBasePath,
	}
	ts.aofMu.tenant = ts
	ts.config.Store(&TenantConfig{Version: rand.Text(), Memory: memoryLimit, QPS: qpsLimit, TPS: tpsLimit})
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i] = newRedisDB(ts, i)
	}
	return ts
}

// tenantAOFBarrier 将收集范围与写入顺序锁绑定。普通写只取一次锁，事务和脚本
// 共用一次锁，每条子命令分别 DrainEvictions。无 AOF 的并发写无需启用收集。
// 锁序固定为顺序锁 → 数据锁，解锁时丢弃提前返回路径未取走的记录。
type tenantAOFBarrier struct {
	mu     sync.Mutex
	tenant *TenantStore
}

func (b *tenantAOFBarrier) Lock() {
	b.mu.Lock()
	b.tenant.mu.Lock()
	b.tenant.collectEvictions = true
	b.tenant.mu.Unlock()
}

func (b *tenantAOFBarrier) Unlock() {
	b.tenant.mu.Lock()
	b.tenant.collectEvictions = false
	b.tenant.pendingEvictions = nil
	b.tenant.mu.Unlock()
	b.mu.Unlock()
}

// WithAOFBarrier 在持有本租户 aofMu 的情况下执行 fn。
//
// aofMu 把「执行命令 + 追加 AOF」整体串行化，持有它期间不存在改了内存但
// 尚未落盘（或反之）的半截命令对。测试用它按 server.dispatch 的加锁顺序
// 模拟在线写路径。
func (ts *TenantStore) WithAOFBarrier(fn func()) {
	ts.aofMu.Lock()
	defer ts.aofMu.Unlock()
	fn()
}

func (ts *TenantStore) StorageMode() StorageMode { return ts.storageMode }

func (ts *TenantStore) SetStorageMode(mode StorageMode) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if mode == ts.storageMode {
		return nil
	}
	if ts.GetKeyCountUnsafe() != 0 {
		return errors.New("storage_mode can only be changed for an empty tenant")
	}
	ts.storageMode = mode
	if mode == StorageModeDiskKV {
		ts.diskKV = newTenantDiskKV(ts.InstanceID, ts.diskKVBase)
	}
	return nil
}

func (ts *TenantStore) GetKeyCountUnsafe() int {
	n := 0
	for i := 0; i < NumDBs; i++ {
		n += len(ts.dbs[i].entries)
	}
	return n
}

// GetDB 获取指定索引的数据库（0-15）
func (ts *TenantStore) GetDB(index int) *RedisDB {
	if index < 0 || index >= NumDBs {
		return ts.dbs[0]
	}
	return ts.dbs[index]
}

// CheckPassword 检查密码
func (ts *TenantStore) CheckPassword(pwd string) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	if len(ts.Password) != len(pwd) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(ts.Password), []byte(pwd)) == 1
}

// EstimateMemory 估算「key + 值」的完整内存占用，口径见 memsize.go。
//
// 保留 interface{} 签名是为了兼容既有调用点；新代码优先直接用
// keyBaseSize 与对应类型的 xxxTotalSize，类型明确、也不用走反射式的类型断言。
func (ts *TenantStore) EstimateMemory(key string, value interface{}) int64 {
	size := keyBaseSize(key)
	switch v := value.(type) {
	case string:
		if ts.storageMode == StorageModeMemory {
			size += stringValueSize(v)
		}
	case map[string]string:
		size += hashTotalSize(v)
	case *List:
		size += listTotalSize(v)
	case map[string]struct{}:
		size += setTotalSize(v)
	case *SortedSet:
		size += zsetTotalSize(v)
	case *Stream:
		size += streamTotalSize(v)
	}
	return size
}

// SetUsedBytesUnsafe 设置已使用内存，调用方必须已持有写锁（用于持久化恢复）
func (ts *TenantStore) SetUsedBytesUnsafe(bytes int64) {
	ts.usedBytes = bytes
}

// GetUsedBytes 获取已使用内存
func (ts *TenantStore) GetUsedBytes() int64 {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.usedBytes
}

// 配额是原子量，读写都不需要持有 tenant 锁。
// Unsafe 后缀的变体保留下来是为了兼容既有调用方（持久化路径在锁内调用）。

// GetMemoryLimit 获取内存限制
func (ts *TenantStore) GetMemoryLimit() int64 { return ts.config.Load().Memory }

// GetQPSLimit 获取 QPS 限制
func (ts *TenantStore) GetQPSLimit() int { return ts.config.Load().QPS }

// GetTPSLimit 获取 TPS 限制
func (ts *TenantStore) GetTPSLimit() int { return ts.config.Load().TPS }

// MemoryLimitUnsafe 返回内存限制。
func (ts *TenantStore) MemoryLimitUnsafe() int64 { return ts.config.Load().Memory }

// QPSLimitUnsafe 返回 QPS 限制。
func (ts *TenantStore) QPSLimitUnsafe() int { return ts.config.Load().QPS }

// TPSLimitUnsafe 返回 TPS 限制。
func (ts *TenantStore) TPSLimitUnsafe() int { return ts.config.Load().TPS }

// SetMemoryLimit 设置内存限制
func (ts *TenantStore) SetMemoryLimit(limit int64) {
	ts.changeConfig(func(c *TenantConfig) { c.Memory = limit })
}

// SetQPSLimit 设置 QPS 限制
func (ts *TenantStore) SetQPSLimit(limit int) {
	ts.changeConfig(func(c *TenantConfig) { c.QPS = limit })
}

// SetTPSLimit 设置 TPS 限制
func (ts *TenantStore) SetTPSLimit(limit int) {
	ts.changeConfig(func(c *TenantConfig) { c.TPS = limit })
}

// SetPassword 设置密码
func (ts *TenantStore) SetPassword(pwd string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.Password = pwd
	ts.changeConfig(func(*TenantConfig) {})
}

// GetKeyCount 获取租户总 key 数量（所有 16 个 db 之和）
func (ts *TenantStore) GetKeyCount() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	n := 0
	for i := 0; i < NumDBs; i++ {
		n += len(ts.dbs[i].entries)
	}
	return n
}

// Flush 清空所有 16 个数据库
func (ts *TenantStore) Flush() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.blocking.retireStreams()
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i] = newRedisDB(ts, i)
	}
	ts.usedBytes = 0
	if ts.diskKV != nil {
		_ = ts.diskKV.clearAll()
	}
}

// TenantManager 管理所有租户
type TenantManager struct {
	requests   requestCounters
	mu         sync.RWMutex
	tenants    map[string]*TenantStore
	diskKVBase string

	// tenantIndex 是只读快照，供每条 Redis 命令的租户查找使用。
	// 租户增删/恢复属于低频控制面操作，发布时复制一次 map；数据面因此
	// 只做 atomic load + map lookup，不再让所有连接争抢同一把 RWMutex。
	tenantIndex atomic.Pointer[tenantIndex]

	collector *expirationCollector
}

type tenantIndex map[string]*TenantStore

// NewTenantManager 创建租户管理器并启动全局过期回收器。
// 调用方应在退出前调用 Close 停止回收 goroutine。
func NewTenantManager() *TenantManager {
	return newTenantManager(diskKVBasePath, true)
}

// NewTenantManagerForPersistence 创建使用独立磁盘 KV 根目录、且不启动过期
// 回收 goroutine 的 manager。它只供后台持久化折叠使用，避免临时实例打开
// 或改写在线租户的 Pebble，也避免清理临时目录时与 collector 竞态。
func NewTenantManagerForPersistence(basePath string) *TenantManager {
	return newTenantManager(basePath, false)
}

func newTenantManager(basePath string, startCollector bool) *TenantManager {
	startRateClock()
	tm := &TenantManager{
		tenants:    make(map[string]*TenantStore),
		diskKVBase: basePath,
	}
	tm.publishTenantIndexUnsafe()
	if startCollector {
		tm.collector = newExpirationCollector(tm)
		tm.collector.start()
	}
	return tm
}

// NewTenantForPersistence 按 manager 的磁盘根目录构造尚未安装的租户。
// RDB 解码先完整校验快照，再通过 SetTenant 原子安装，因此构造与安装分开。
func (tm *TenantManager) NewTenantForPersistence(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) *TenantStore {
	return newTenantStore(instanceID, password, memoryLimit, qpsLimit, tpsLimit, tm.diskKVBase)
}

// publishTenantIndexUnsafe 发布当前租户表的不可变副本。调用方必须持有 tm.mu
// 写锁，或像构造函数一样尚未把 tm 暴露给其他 goroutine。
func (tm *TenantManager) publishTenantIndexUnsafe() {
	index := make(tenantIndex, len(tm.tenants))
	for id, tenant := range tm.tenants {
		index[id] = tenant
	}
	if old := tm.tenantIndex.Swap(&index); old != nil {
		for id, t := range *old {
			if index[id] != t {
				t.blocking.retireStreams()
			}
		}
	}
}

// LockSnapshot 在数据锁之前进入事务屏障，防止快照只包含 EXEC 或脚本的部分写入。
func (ts *TenantStore) LockSnapshot() func() {
	shard := ts.txMu.RLock(0)
	ts.mu.RLock()
	return func() {
		ts.mu.RUnlock()
		ts.txMu.RUnlock(shard)
	}
}

// CloseStorage 释放未安装的恢复对象或已经退出服务的租户持有的 Pebble 句柄。
func (ts *TenantStore) CloseStorage() error {
	if ts.diskKV == nil {
		return nil
	}
	return ts.diskKV.retire()
}

// Close 停止后台过期回收，供进程退出时调用。
func (tm *TenantManager) Close() {
	if tm.collector != nil {
		tm.collector.stop()
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	for _, tenant := range tm.tenants {
		tenant.blocking.retireStreams()
		if err := tenant.CloseStorage(); err != nil {
			logger.Error("failed to close tenant disk KV", "error", err)
		}
	}
}

// CreateTenant 创建租户
func (tm *TenantManager) CreateTenant(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	return tm.CreateTenantWithStorageMode(instanceID, password, memoryLimit, qpsLimit, tpsLimit, StorageModeMemory)
}

func (tm *TenantManager) CreateTenantWithStorageMode(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int, mode StorageMode) error {
	return tm.CreateTenantWithPolicy(instanceID, password, memoryLimit, qpsLimit, tpsLimit, mode, EvictNone)
}

func (tm *TenantManager) CreateTenantWithPolicy(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int, mode StorageMode, policy EvictionPolicy) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if _, exists := tm.tenants[instanceID]; exists {
		return ErrTenantExists
	}

	tenant := tm.NewTenantForPersistence(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
	if err := tenant.SetStorageMode(mode); err != nil {
		return err
	}
	tenant.SetEvictionPolicy(policy)
	tm.tenants[instanceID] = tenant
	tm.publishTenantIndexUnsafe()
	return nil
}

// GetTenant 获取租户
func (tm *TenantManager) GetTenant(instanceID string) (*TenantStore, error) {
	index := tm.tenantIndex.Load()
	if index == nil {
		return nil, ErrTenantNotFound
	}
	tenant, exists := (*index)[instanceID]
	if !exists {
		return nil, ErrTenantNotFound
	}
	return tenant, nil
}

// DeleteTenant 删除租户
func (tm *TenantManager) DeleteTenant(instanceID string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tenant, exists := tm.tenants[instanceID]
	if !exists {
		return ErrTenantNotFound
	}
	delete(tm.tenants, instanceID)
	tm.publishTenantIndexUnsafe()
	if tenant.diskKV != nil {
		return tenant.diskKV.destroy()
	}
	return nil
}

// ListTenants 列出所有租户 ID
func (tm *TenantManager) ListTenants() []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	ids := make([]string, 0, len(tm.tenants))
	for id := range tm.tenants {
		ids = append(ids, id)
	}
	return ids
}

// GetTenantCount 获取租户数量
func (tm *TenantManager) GetTenantCount() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return len(tm.tenants)
}

// GetTotalUsedBytes 获取所有租户的已用内存总和
func (tm *TenantManager) GetTotalUsedBytes() int64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var total int64
	for _, t := range tm.tenants {
		total += t.GetUsedBytes()
	}
	return total
}

// GetTotalQPS 包含未认证请求和提前返回的命令。
func (tm *TenantManager) GetTotalQPS() int { return tm.requests.second.current(nowSecond()) }

// SetTenant 设置租户（用于持久化恢复）
func (tm *TenantManager) SetTenant(tenant *TenantStore) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.tenants[tenant.InstanceID] = tenant
	tm.publishTenantIndexUnsafe()
}

// Lock 锁定租户（用于持久化）
func (ts *TenantStore) Lock() {
	ts.mu.Lock()
}

// Unlock 解锁租户（用于持久化）
func (ts *TenantStore) Unlock() {
	ts.mu.Unlock()
}

// RLock 读锁定租户（用于持久化）
func (ts *TenantStore) RLock() {
	ts.mu.RLock()
}

// RUnlock 读解锁租户（用于持久化）
func (ts *TenantStore) RUnlock() {
	ts.mu.RUnlock()
}

// GetDBForPersistence 获取指定 db 用于持久化（0-15）
func (ts *TenantStore) GetDBForPersistence(index int) *RedisDB {
	if index < 0 || index >= NumDBs {
		return ts.dbs[0]
	}
	return ts.dbs[index]
}
