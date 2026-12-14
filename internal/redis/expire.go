package redis

import (
	"sync"
	"time"
)

// 过期回收参数，取值参考 Redis 的主动过期循环。
const (
	// expireCycleInterval 主动过期循环的间隔，相当于 Redis 的 hz=10
	expireCycleInterval = 100 * time.Millisecond
	// expireSampleSize 单轮从一个 db 的 ttl 表中抽样的 key 数量
	expireSampleSize = 20
	// expireMaxRounds 单个 db 单次循环内最多重复抽样的轮数，防止长时间占锁
	expireMaxRounds = 16
	// expireContinueRatio 一轮中过期比例超过该值时继续抽样下一轮
	expireContinueRatio = 0.25
)

// expirationCollector 是全租户共用的主动过期回收器。
//
// 旧实现给每个租户开一个 goroutine + 1 秒 ticker，每次持写锁全量遍历
// 16 个 db 的 ttl 表。一万个租户就是一万个 goroutine 每秒做一次全量扫描，
// 与 key 总量成正比的停顿会直接打在业务命令上。
//
// 现在改成单个 goroutine 轮询所有租户，并采用 Redis 的抽样策略：每轮只看
// 少量 key，过期比例高就多来几轮，比例低就走开。单次持锁的工作量因此有
// 确定上界，与 keyspace 大小无关。
type expirationCollector struct {
	manager *TenantManager
	gate    sync.Mutex // 与暂停、恢复同步，保证暂停返回后没有正在进行的回收
	pauses  int
	wg      sync.WaitGroup

	stopOnce sync.Once
	stopCh   chan struct{}
	// 供测试同步使用：每完成一轮全量轮询发一个信号（非阻塞）
	cycleDone chan struct{}
}

func newExpirationCollector(m *TenantManager) *expirationCollector {
	return &expirationCollector{
		manager:   m,
		stopCh:    make(chan struct{}),
		cycleDone: make(chan struct{}, 1),
	}
}

func (c *expirationCollector) start() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(expireCycleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// LRU 时钟搭这趟车推进，省掉命令路径上的 time.Now()
				advanceLRUClock()
				c.runCycle()
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *expirationCollector) stop() {
	c.stopOnce.Do(func() { close(c.stopCh) })
	c.wg.Wait()
}

// PauseExpiration 保留历史基线中的 TTL，直到相关日志全部应用。允许嵌套暂停。
func (tm *TenantManager) PauseExpiration() func() {
	c := tm.collector
	if c == nil {
		return func() {}
	}
	c.gate.Lock()
	c.pauses++
	c.gate.Unlock()
	return sync.OnceFunc(func() {
		c.gate.Lock()
		c.pauses--
		c.gate.Unlock()
	})
}

// runCycle 对当前所有租户各做一次抽样回收。
func (c *expirationCollector) runCycle() {
	c.gate.Lock()
	defer c.gate.Unlock()
	if c.pauses != 0 {
		return
	}
	// 先快照租户列表，避免持有 manager 锁时去抢租户锁
	c.manager.mu.RLock()
	tenants := make([]*TenantStore, 0, len(c.manager.tenants))
	for _, t := range c.manager.tenants {
		tenants = append(tenants, t)
	}
	c.manager.mu.RUnlock()

	for _, tenant := range tenants {
		select {
		case <-c.stopCh:
			return
		default:
		}
		tenant.collectExpired()
	}

	select {
	case c.cycleDone <- struct{}{}:
	default:
	}
}

// collectExpired 对该租户的所有逻辑库做一次抽样过期回收。
func (ts *TenantStore) collectExpired() {
	shard := ts.txMu.RLock(0)
	defer ts.txMu.RUnlock(shard)
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i].collectExpired()
	}
}

// collectExpired 抽样回收单个 db 的过期 key。
//
// 每轮独立获取写锁，轮与轮之间释放，让业务命令有机会插进来；
// 过期密度低时提前退出，避免为了几个 key 反复抢锁。
func (db *RedisDB) collectExpired() {
	for round := 0; round < expireMaxRounds; round++ {
		sampled, expired := db.collectExpiredRound()
		if sampled == 0 || float64(expired) <= float64(sampled)*expireContinueRatio {
			return
		}
	}
}

// collectExpiredRound 执行一轮抽样，返回抽样数与实际回收数。
func (db *RedisDB) collectExpiredRound() (sampled, expired int) {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()

	if len(db.ttlKeys) == 0 {
		return 0, 0
	}

	nowNano := time.Now().UnixNano()
	if at := db.tenant.appliedAt.Load(); ReplicaMode.Load() && at < nowNano {
		nowNano = at
	}
	// Go 的 map 遍历起点是随机的，直接截断前 N 个即可视作随机抽样
	victims := make([]string, 0, expireSampleSize)
	for key, expireAt := range db.ttlKeys {
		sampled++
		if e, ok := db.entries[key]; ok && e.hasTTL() && nowNano >= expireAt {
			victims = append(victims, key)
		}
		if sampled >= expireSampleSize {
			break
		}
	}

	for _, key := range victims {
		if db.deleteKeyUnsafe(key) {
			db.tenant.watch.touch(db.index, []string{key})
			expired++
		}
	}
	db.tenant.expiredKeys.Add(int64(expired))
	return sampled, expired
}
