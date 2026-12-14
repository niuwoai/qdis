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

// hasRoomUnsafe 适用于没有依赖键的写入。调用方必须已持有租户写锁。
func (ts *TenantStore) hasRoomUnsafe(add int64) bool {
	return ts.hasRoomExceptUnsafe(add, nil)
}

// hasRoomExceptUnsafe 为净增量腾出空间，保护指定逻辑库内的源键和目标键。
// 必须在租户写锁内完成参数、类型和条件检查后调用，成功后立即提交写入。
func (ts *TenantStore) hasRoomExceptUnsafe(add int64, db *RedisDB, keys ...string) bool {
	return ts.hasRoomWithSourceUnsafe(add, nil, db, keys...)
}

// source 可以位于其他逻辑库，不能用目标库中的同名键代替。
func (ts *TenantStore) hasRoomWithSourceUnsafe(add int64, source *entry, db *RedisDB, keys ...string) bool {
	// 日志包含在线写入已经裁决的 DEL，回放时不能重新随机抽样淘汰。
	if ts.replayAt.Load() != 0 || ReplicaMode.Load() {
		return true
	}
	limit := ts.GetMemoryLimit()
	if limit < 0 || add > limit {
		return false
	}
	// 先减后比，避免 usedBytes + add 回绕。运行时下调过配额的租户
	// 即使本次写入是负增量，也按写入后的总用量判断。
	if add <= limit-ts.usedBytes {
		return true
	}
	policy := ts.EvictionPolicy()
	if policy == EvictNone {
		return false
	}

	// 同一把写锁保证条目指针稳定。用指针排除保护键和已选键，其他库的
	// 同名键仍可淘汰。仅在确实需要腾空间时构造集合。
	excluded := make(map[*entry]struct{})
	if source != nil {
		excluded[source] = struct{}{}
	}
	if db != nil {
		for _, key := range keys {
			if e := db.entries[key]; e != nil {
				excluded[e] = struct{}{}
			}
		}
	}
	need := ts.usedBytes - (limit - add)
	var victims []evictedKey
	for len(victims) < evictionMaxRounds {
		var best evictionCandidate
		for _, candidateDB := range ts.dbs {
			if len(candidateDB.order) == 0 {
				continue
			}
			c := candidateDB.sampleVictimUnsafe(policy, excluded)
			if c.found && (!best.found || c.score < best.score) {
				best = c
			}
		}
		if !best.found {
			return false
		}
		e := best.db.entries[best.key]
		excluded[e] = struct{}{}
		victims = append(victims, evictedKey{db: best.db.index, key: best.key})
		need -= best.db.estimateEntryMemoryUnsafe(best.key, e)
		if need <= 0 {
			return ts.applyEvictionsUnsafe(victims)
		}
	}
	// 候选不足或用尽轮次时，数据、统计、WATCH 和待传播队列均未变化。
	return false
}

// applyEvictionsUnsafe 在完整计划可行后一次性提交。数据锁内只通知 WATCH，
// 显式 DEL 由顺序锁内的调用方在释放数据锁后取出。
func (ts *TenantStore) applyEvictionsUnsafe(victims []evictedKey) bool {
	if ts.storageMode == StorageModeDiskKV && !ts.evictDiskStringsUnsafe(victims) {
		return false
	}
	for _, victim := range victims {
		db := ts.dbs[victim.db]
		db.removeEntryUnsafe(victim.key, db.entries[victim.key])
		ts.watch.touch(victim.db, []string{victim.key})
	}
	ts.evictedKeys.Add(int64(len(victims)))
	if ts.collectEvictions {
		if len(ts.pendingEvictions) == 0 {
			ts.pendingEvictions = victims
		} else {
			ts.pendingEvictions = append(ts.pendingEvictions, victims...)
		}
	}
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

// sampleVictimUnsafe 在单个逻辑库内抽样。调用方必须已持有租户写锁。
func (db *RedisDB) sampleVictimUnsafe(policy EvictionPolicy, excluded map[*entry]struct{}) evictionCandidate {
	var best evictionCandidate
	volatile := policy.volatileOnly()
	consider := func(key string) bool {
		e := db.entries[key]
		if _, skip := excluded[e]; skip || e == nil || (volatile && !e.hasTTL()) {
			return false
		}
		var score int64
		switch policy {
		case EvictAllKeysLRU, EvictVolatileLRU:
			score = int64(e.lru)
		case EvictVolatileTTL:
			score = db.ttlKeys[key]
		default:
			score = int64(rand.Int31())
		}
		if !best.found || score < best.score {
			best = evictionCandidate{db: db, key: key, score: score, found: true}
		}
		return true
	}

	if volatile {
		// 直接从 TTL 索引抽样，即使只有一个带 TTL 的候选也不会随机误拒。
		sampled := 0
		for key := range db.ttlKeys {
			if !consider(key) {
				continue
			}
			sampled++
			if sampled == evictionSampleSize {
				break
			}
		}
		return best
	}
	for i := 0; i < evictionSampleSize; i++ {
		consider(db.orderKeyUnsafe(rand.Intn(len(db.order))))
	}
	if !best.found {
		// 随机样本全是保护键或已选键时，找出遗漏的候选再决定是否拒绝。
		for key := range db.entries {
			consider(key)
			if best.found {
				break
			}
		}
	}
	return best
}

// EvictionPolicy 返回租户当前的淘汰策略。
func (ts *TenantStore) EvictionPolicy() EvictionPolicy {
	return ts.config.Load().Policy
}

// SetEvictionPolicy 设置淘汰策略。
func (ts *TenantStore) SetEvictionPolicy(p EvictionPolicy) {
	ts.changeConfig(func(c *TenantConfig) { c.Policy = p })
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
