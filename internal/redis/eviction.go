package redis

import (
	"math/rand"
	"strings"
	"sync/atomic"
)

// EvictionPolicy 是租户的内存淘汰策略。
type EvictionPolicy int32

const (
	// EvictNone 内存达限时写入直接报错，不淘汰任何数据。
	// 这是默认值，也是本版之前唯一的行为——存量租户升级后表现不变。
	EvictNone EvictionPolicy = iota
	EvictAllKeysLRU
	EvictVolatileLRU
	EvictAllKeysRandom
	EvictVolatileRandom
	EvictVolatileTTL
)

// 策略名与 Redis 的 maxmemory-policy 取值一致。
var evictionPolicyNames = map[EvictionPolicy]string{
	EvictNone:           "noeviction",
	EvictAllKeysLRU:     "allkeys-lru",
	EvictVolatileLRU:    "volatile-lru",
	EvictAllKeysRandom:  "allkeys-random",
	EvictVolatileRandom: "volatile-random",
	EvictVolatileTTL:    "volatile-ttl",
}

// String 返回策略名。
func (p EvictionPolicy) String() string {
	if name, ok := evictionPolicyNames[p]; ok {
		return name
	}
	return "noeviction"
}

// volatileOnly 报告该策略是否只淘汰设置了 TTL 的 key。
func (p EvictionPolicy) volatileOnly() bool {
	switch p {
	case EvictVolatileLRU, EvictVolatileRandom, EvictVolatileTTL:
		return true
	}
	return false
}

// usesLRU 报告该策略是否需要维护访问时间。
// 只有需要时才在命令路径上更新 LRU 时钟，默认策略下这条开销为零。
func (p EvictionPolicy) usesLRU() bool {
	return p == EvictAllKeysLRU || p == EvictVolatileLRU
}

// ParseEvictionPolicy 解析策略名，返回 ok=false 表示不认识。
func ParseEvictionPolicy(name string) (EvictionPolicy, bool) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	if normalized == "" {
		return EvictNone, true
	}
	for policy, n := range evictionPolicyNames {
		if n == normalized {
			return policy, true
		}
	}
	return EvictNone, false
}

// EvictionPolicyNames 返回全部合法取值，供接口报错时提示。
func EvictionPolicyNames() []string {
	// 按枚举顺序输出，保证提示信息稳定
	out := make([]string, 0, len(evictionPolicyNames))
	for p := EvictNone; p <= EvictVolatileTTL; p++ {
		out = append(out, p.String())
	}
	return out
}

// lruClock 是全局的粗粒度访问时钟（单位：0.1 秒）。
//
// 不用 time.Now()：LRU 时钟要在每条命令上更新，一次 time.Now() 约 30 纳秒，
// 放在 100 纳秒量级的命令路径上太重。这里由过期回收器的 ticker 顺带推进，
// 读取只是一次原子加载。0.1 秒的精度对 LRU 判断完全够用。
var lruClock atomic.Uint32

func advanceLRUClock() {
	lruClock.Add(1)
}

func currentLRUClock() uint32 {
	return lruClock.Load()
}

// touchLRUUnsafe 记录 key 的最近访问时间。调用方必须已持有 tenant 锁。
func (db *RedisDB) touchLRUUnsafe(key string) {
	if e, ok := db.entries[key]; ok {
		e.lru = currentLRUClock()
	}
}

// evictionCandidate 是一次抽样中选出的淘汰对象。
type evictionCandidate struct {
	db    *RedisDB
	key   string
	score int64 // 越小越该被淘汰
	found bool
}

// 抽样参数，语义对齐 Redis 的 maxmemory-samples。
const (
	evictionSampleSize = 5
	// evictionMaxRounds 单次淘汰循环的上限，防止在无可淘汰对象时空转
	evictionMaxRounds = 1000
)

// hasRoomUnsafe 判断本次写入能否放下；放不下时按淘汰策略腾空间后再判断一次。
// 调用方必须已持有 tenant 写锁。
//
// 注意这里腾的是「够放下 delta」而不只是「回到上限以内」：写命令的限额判断
// 是硬前置检查，只把内存降到上限以下的话，紧接着的写入照样会被拒绝。
//
// 采用抽样而非全局排序：精确 LRU 需要维护一条链表并在每次访问时移动节点，
// 代价压在读路径上；Redis 同样选择了抽样近似。
func (ts *TenantStore) hasRoomUnsafe(delta int64) bool {
	// 从节点不做配额与淘汰裁决：主节点已经裁决过，流里带着淘汰产生的
	// 显式 DEL。从节点若自行按随机抽样淘汰，主从必然分叉。
	if ReplicaMode.Load() {
		return true
	}
	limit := ts.memoryLimit.Load()
	if ts.usedBytes+delta <= limit {
		return true
	}

	policy := ts.EvictionPolicy()
	if policy == EvictNone {
		return false
	}
	for round := 0; round < evictionMaxRounds; round++ {
		if !ts.evictOneUnsafe(policy) {
			// 没有可淘汰的对象了（例如 volatile-* 策略下全是永久 key）
			return false
		}
		if ts.usedBytes+delta <= limit {
			return true
		}
	}
	return ts.usedBytes+delta <= limit
}

// evictOneUnsafe 抽样并淘汰一个 key，返回是否真的淘汰了。
// 调用方必须已持有 tenant 写锁。
func (ts *TenantStore) evictOneUnsafe(policy EvictionPolicy) bool {
	best := evictionCandidate{score: 0}
	for i := 0; i < NumDBs; i++ {
		db := ts.dbs[i]
		if len(db.order) == 0 {
			continue
		}
		if c := db.sampleVictimUnsafe(policy); c.found {
			if !best.found || c.score < best.score {
				best = c
			}
		}
	}

	if !best.found {
		return false
	}
	best.db.deleteKeyUnsafe(best.key)
	ts.evictedKeys.Add(1)
	ts.pendingEvictions = append(ts.pendingEvictions, evictedKey{db: best.db.index, key: best.key})
	return true
}

// evictedKey 是一次待传播的淘汰记录。
type evictedKey struct {
	db  int
	key string
}

// drainEvictionsUnsafe 取走并清空待传播的淘汰记录。调用方必须已持有 tenant 写锁。
func (ts *TenantStore) drainEvictionsUnsafe() []evictedKey {
	if len(ts.pendingEvictions) == 0 {
		return nil
	}
	out := ts.pendingEvictions
	ts.pendingEvictions = nil
	return out
}

// DrainEvictions 加锁版；供 dispatch 在命令执行完毕后取走记录。
func (ts *TenantStore) DrainEvictions() []evictedKey {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.drainEvictionsUnsafe()
}

// sampleVictimUnsafe 在单个逻辑库内抽样并挑出最该淘汰的 key。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) sampleVictimUnsafe(policy EvictionPolicy) evictionCandidate {
	best := evictionCandidate{db: db}
	total := len(db.order)
	if total == 0 {
		return best
	}

	for i := 0; i < evictionSampleSize; i++ {
		pos := rand.Intn(total)
		key := db.orderKeyUnsafe(pos)
		e, ok := db.entries[key]
		if !ok {
			continue
		}
		if policy.volatileOnly() && !e.hasTTL() {
			continue
		}

		var score int64
		switch policy {
		case EvictAllKeysLRU, EvictVolatileLRU:
			// 越久未访问越该淘汰，因此直接用时钟值作为分数
			score = int64(e.lru)
		case EvictVolatileTTL:
			// 越早过期越该淘汰
			score = db.ttlKeys[key]
		default: // random 系列
			score = int64(rand.Int31())
		}

		if !best.found || score < best.score {
			best = evictionCandidate{db: db, key: key, score: score, found: true}
		}
	}
	return best
}

// EvictionPolicy 返回租户当前的淘汰策略。
func (ts *TenantStore) EvictionPolicy() EvictionPolicy {
	return EvictionPolicy(ts.evictionPolicy.Load())
}

// SetEvictionPolicy 设置淘汰策略。
func (ts *TenantStore) SetEvictionPolicy(p EvictionPolicy) {
	ts.evictionPolicy.Store(int32(p))
}

// EvictedKeys 返回累计淘汰的 key 数量，供监控使用。
func (ts *TenantStore) EvictedKeys() int64 {
	return ts.evictedKeys.Load()
}

// maintainLRU 报告是否需要在命令路径上更新访问时间。
func (ts *TenantStore) maintainLRU() bool {
	return ts.EvictionPolicy().usesLRU()
}

// ReplicaMode 标记本进程是否处于从节点模式。
//
// 进程级而非租户级：一个节点要么整体是主、要么整体是从。从节点模式下
// 写命令在 dispatch 层被拒（复制应用走 routeCommand 不受影响），
// 配额与淘汰裁决交由主节点的复制流。promote 时清除。
var ReplicaMode atomic.Bool

// ExpiredKeys 返回累计因 TTL 到期被回收的 key 数，供监控使用。
func (ts *TenantStore) ExpiredKeys() int64 { return ts.expiredKeys.Load() }
