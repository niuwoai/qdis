package redis

import (
	"sync"
	"sync/atomic"
	"time"
)

// cachedRateSecond 由一个进程级 100ms 时钟推进。QPS/TPS 是秒级窗口，
// 无需每条命令都调用 time.Now；最多 100ms 的边界滞后换掉热路径上的系统时钟
// 读取。
var cachedRateSecond atomic.Uint32
var rateClockOnce sync.Once

func refreshRateClock() {
	cachedRateSecond.Store(uint32(time.Now().Unix()))
}

func startRateClock() {
	refreshRateClock()
	rateClockOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for range ticker.C {
				refreshRateClock()
			}
		}()
	})
}

// rateCounter 是一个无锁的秒级滑动窗口计数器。
//
// 之所以不用互斥锁：限流发生在**每一条命令**的最前面，包括只读命令。
// 用 tenant 的写锁去保护两个整数，等于把整个租户的所有请求串行化，
// RWMutex 的读路径会彻底失效——这是此前多核比单核更慢的主因之一。
//
// 状态压缩进一个 uint64 以便单次 CAS 完成「判断窗口 + 累加」：
//
//	高 32 位：窗口编号（Unix 秒），低 32 位：本窗口内已计数
//
// 窗口编号用 Unix 秒可用到 2106 年，届时会回绕成新窗口，不影响正确性。
type rateCounter struct {
	state atomic.Uint64
}

const rateCounterBucketShift = 32

func packRateState(bucket, count uint32) uint64 {
	return uint64(bucket)<<rateCounterBucketShift | uint64(count)
}

// rateBucketAfter 用带符号差值比较会自然处理 uint32 秒钟在 2106 年的回绕；
// 两次相邻请求不可能跨越 2^31 秒，因此半区间比较没有歧义。
func rateBucketAfter(a, b uint32) bool {
	return int32(a-b) > 0
}

// allow 在未超限时计数并返回 true。limit <= 0 视为不限流。
func (rc *rateCounter) allow(limit int64, nowSec uint32) bool {
	if limit <= 0 {
		return true
	}
	for {
		old := rc.state.Load()
		bucket := uint32(old >> rateCounterBucketShift)
		count := uint32(old)

		if bucket == nowSec || rateBucketAfter(bucket, nowSec) {
			// 已处于当前窗口时用原子 Add：同一租户的几十条连接会共同更新
			// 这一个缓存行，CAS 失败后在 Go 层重试会形成明显的争用风暴。
			// Add 自己完成一次 RMW；只有窗口切换和超过上限才走 CAS 慢路。
			//
			// bucket 晚于 nowSec 表示调用方在时钟推进前读到了旧秒数、随后
			// 被抢占；这次请求直接计入已发布的新窗口，不能把状态倒拨回旧秒。
			if int64(count) >= limit {
				return false
			}
			added := rc.state.Add(1)
			addedBucket := uint32(added >> rateCounterBucketShift)
			addedCount := uint32(added)
			if int64(addedCount) <= limit {
				return true
			}
			// 多个请求可能同时从 limit-1 起跑。只有第一个递增到 limit
			// 的请求放行，其余请求撤销自己的递增，保持 current 精确等于
			// 已放行次数。若期间已切到下一窗口，递增实际落在新窗口，
			// rollback 也会按 addedBucket 撤销，不会污染别的窗口。
			rc.rollback(addedBucket)
			return false
		}

		// 进入新窗口时仍需 CAS，确保并发的第一个请求负责重置，其他请求
		// 回到上面的 Add 快路。控制面时钟每秒只触发一次这条分支。
		if rc.state.CompareAndSwap(old, packRateState(nowSec, 1)) {
			return true
		}
	}
}

// rollback 撤销一次未获放行的递增。只在达到限额的慢路径调用。
func (rc *rateCounter) rollback(bucket uint32) {
	for {
		old := rc.state.Load()
		if uint32(old>>rateCounterBucketShift) != bucket {
			return
		}
		count := uint32(old)
		if count == 0 {
			return
		}
		if rc.state.CompareAndSwap(old, packRateState(bucket, count-1)) {
			return
		}
	}
}

// current 返回当前窗口内的计数，窗口已过期则为 0。
func (rc *rateCounter) current(nowSec uint32) int {
	state := rc.state.Load()
	if uint32(state>>rateCounterBucketShift) != nowSec {
		return 0
	}
	return int(uint32(state))
}

func nowSecond() uint32 {
	return cachedRateSecond.Load()
}

// CheckQPS 检查 QPS 限制（总命令数/秒）
func (ts *TenantStore) CheckQPS() error {
	if ts.qps.allow(int64(ts.GetQPSLimit()), nowSecond()) {
		return nil
	}
	return ErrRateLimit
}

// CheckTPS 检查 TPS 限制（写命令数/秒）
func (ts *TenantStore) CheckTPS() error {
	if ts.tps.allow(int64(ts.GetTPSLimit()), nowSecond()) {
		return nil
	}
	return ErrTPSLimit
}

// GetCurrentQPS 返回当前秒内的 QPS（不递增计数器，仅读取）
func (ts *TenantStore) GetCurrentQPS() int {
	return ts.qps.current(nowSecond())
}
