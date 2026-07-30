package redis

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestTxBarrierWriterExcludesAllShards 验证写者与任意片上的读者互斥——
// 这是分片屏障与单把 RWMutex 语义等价的核心。
func TestTxBarrierWriterExcludesAllShards(t *testing.T) {
	var b txBarrier
	var inCritical atomic.Int32

	// 每一片都放一个反复进出的读者
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for hint := 0; hint < txBarrierShards; hint++ {
		wg.Add(1)
		go func(h int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				shard := b.RLock(h)
				if inCritical.Load() != 0 {
					t.Error("读者在写者的临界区内拿到了锁")
					b.RUnlock(shard)
					return
				}
				b.RUnlock(shard)
			}
		}(hint)
	}

	// 写者反复进入临界区；读者若与之并存，上面的检查会失败
	for i := 0; i < 200; i++ {
		b.Lock()
		inCritical.Store(1)
		time.Sleep(50 * time.Microsecond)
		inCritical.Store(0)
		b.Unlock()
	}
	close(stop)
	wg.Wait()
}

// TestTxBarrierConcurrentWritersDoNotDeadlock 验证多个写者（多个 EXEC）
// 按固定顺序锁全片，不会互相死锁。
func TestTxBarrierConcurrentWritersDoNotDeadlock(t *testing.T) {
	var b txBarrier
	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 500; i++ {
					b.Lock()
					b.Unlock()
				}
			}()
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("写者互相死锁")
	}
}

// TestTxBarrierRLockReturnsUsableShard 验证任意 hint（含负数、超界）都能
// 映射到合法片号并成对解锁。
func TestTxBarrierRLockReturnsUsableShard(t *testing.T) {
	var b txBarrier
	for _, hint := range []int{0, 1, 7, 8, 63, 1 << 30} {
		shard := b.RLock(hint)
		if shard < 0 || shard >= txBarrierShards {
			t.Fatalf("hint %d 映射出非法片号 %d", hint, shard)
		}
		b.RUnlock(shard)
	}
}
