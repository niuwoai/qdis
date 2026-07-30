package redis

import (
	"sync"
)

// txBarrierShards 分片数。取 2 的幂以便用掩码选片；8 片覆盖常见核数，
// 每片独占缓存行后，读侧不再有跨核弹跳，片数继续加大收益递减。
const txBarrierShards = 8

// paddedRWMutex 把锁补齐到独立缓存行。
//
// sync.RWMutex 约 24 字节，多个实例会被分配在同一缓存行上——那样分片就
// 白做了：不同片的 readerCount 仍在同一行里互相失效。128 字节对齐同时
// 覆盖 64B 行宽与 Apple Silicon 的 128B 行宽。
type paddedRWMutex struct {
	sync.RWMutex
	_ [104]byte
}

// txBarrier 是读侧分片的事务屏障，语义等价于一把 RWMutex：
//
//   - 普通命令（读者）只对自己那一片 RLock。每条连接按连接序号固定映射到
//     一片，无竞争时的成本与单把 RWMutex 相同，但不同核上的读者不再往
//     同一个 readerCount 上做原子加——pprof 显示那一项占采样 12.3%。
//   - EXEC（写者）按固定顺序锁住全部分片，从而与所有读者互斥。写侧成本
//     升为 8 次加锁，但 EXEC 的频率与普通命令差着数量级，这笔交换合算。
//
// 正确性论证：读者持有任意一片的读锁期间，写者必然阻塞在那一片上，
// 反之亦然——与单把 RWMutex 的互斥关系完全一致。写者之间由「固定顺序
// 锁全片」保证不会死锁。锁序（txBarrier → aof → aofMu → tenant.mu）
// 与原先相同，未引入新的嵌套关系。
type txBarrier struct {
	shards [txBarrierShards]paddedRWMutex
}

// RLock 以 hint（通常是连接序号）选片加读锁，返回实际使用的片号，
// 调用方必须用同一片号解锁。返回值而非让调用方重算，是为了杜绝
// 加锁与解锁算出不同片号这类隐蔽错误。
func (b *txBarrier) RLock(hint int) int {
	shard := hint & (txBarrierShards - 1)
	b.shards[shard].RLock()
	return shard
}

// RUnlock 释放 RLock 返回的那一片。
func (b *txBarrier) RUnlock(shard int) {
	b.shards[shard].RUnlock()
}

// Lock 锁住全部分片（写者）。固定升序，写者之间不会死锁。
func (b *txBarrier) Lock() {
	for i := range b.shards {
		b.shards[i].Lock()
	}
}

// Unlock 释放全部分片。
func (b *txBarrier) Unlock() {
	for i := range b.shards {
		b.shards[i].Unlock()
	}
}
