package redis

// streamWaiter 在整个 BLOCK 生命周期只注册一次。信号合并后重新检查所有流，
// 同组有多个读者竞争时，未读到的连接沿用原始截止时间和注册项。
type streamWaiter struct {
	ready   chan struct{}
	retired <-chan struct{}
}

// 调用者持有租户数据锁（普通读持读锁即可），判空到订阅之间写入者无法插队。
func (r *blockingRegistry) registerStreams(index int, keys []string) *streamWaiter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streams == nil {
		r.streams = make(map[watchKey]map[*streamWaiter]struct{})
	}
	if r.streamDone == nil {
		r.streamDone = make(chan struct{})
	}
	w := &streamWaiter{ready: make(chan struct{}, 1), retired: r.streamDone}
	for _, key := range keys {
		wk := watchKey{db: index, key: key}
		if r.streams[wk] == nil {
			r.streams[wk] = make(map[*streamWaiter]struct{})
		}
		r.streams[wk][w] = struct{}{}
	}
	r.streamCount.Add(1)
	return w
}

func (r *blockingRegistry) unregisterStreams(index int, keys []string, w *streamWaiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, key := range keys {
		wk := watchKey{db: index, key: key}
		delete(r.streams[wk], w)
		if len(r.streams[wk]) == 0 {
			delete(r.streams, wk)
		}
	}
	r.streamCount.Add(-1)
}

// 租户移除或整表换代后，即使旧对象再也没有写入，BLOCK 0 也必须退出。
func (r *blockingRegistry) retireStreams() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streamDone != nil {
		close(r.streamDone)
		r.streamDone = nil
	}
}

// 调用方持有数据写锁。普通读者都能读到同一条消息，组读者竞争各自组的游标。
func (db *RedisDB) signalStream(key string) {
	r := &db.tenant.blocking
	if r.streamCount.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for w := range r.streams[watchKey{db: db.index, key: key}] {
		select {
		case w.ready <- struct{}{}:
		default:
		}
	}
}
