package redis

import (
	"sync/atomic"
	"time"
)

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

// allow 在未超限时计数并返回 true。limit <= 0 视为不限流。
func (rc *rateCounter) allow(limit int64, nowSec uint32) bool {
	if limit <= 0 {
		return true
	}
	for {
		old := rc.state.Load()
		bucket := uint32(old >> rateCounterBucketShift)
		count := uint32(old)

		var next uint64
		if bucket != nowSec {
			// 进入新窗口，计数从 1 重新开始
			next = packRateState(nowSec, 1)
		} else {
			// 超限时直接返回，不再累加：持续洪水下计数器不会无谓增长到溢出
			if int64(count) >= limit {
				return false
			}
			next = packRateState(nowSec, count+1)
		}

		if rc.state.CompareAndSwap(old, next) {
			return true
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
	return uint32(time.Now().Unix())
}

// CheckQPS 检查 QPS 限制（总命令数/秒）
func (ts *TenantStore) CheckQPS() error {
	if ts.qps.allow(ts.qpsLimit.Load(), nowSecond()) {
		return nil
	}
	return ErrRateLimit
}

// CheckTPS 检查 TPS 限制（写命令数/秒）
func (ts *TenantStore) CheckTPS() error {
	if ts.tps.allow(ts.tpsLimit.Load(), nowSecond()) {
		return nil
	}
	return ErrTPSLimit
}

// GetCurrentQPS 返回当前秒内的 QPS（不递增计数器，仅读取）
func (ts *TenantStore) GetCurrentQPS() int {
	return ts.qps.current(nowSecond())
}

// CheckMemory 检查内存限制（写操作前调用）
func (ts *TenantStore) CheckMemory(delta int64) error {
	if ts.GetUsedBytes()+delta > ts.memoryLimit.Load() {
		return ErrMemoryLimit
	}
	return nil
}
