package persistence

// LogSample 只反映当前已知的写入状态。不会把文件路径、内容或错误原文交给控制台。
type LogSample struct {
	Fsync          string
	Epoch          int64
	Written        int64
	Bytes          int64
	RewriteRunning bool
	Fault          bool
}

// SampleLog 与 Position 不同：绝不为诊断触发 flush、唤醒复制或排队等待磁盘写入。
func (a *AOF) SampleLog() (LogSample, bool) {
	if !a.writeMu.TryLock() {
		return LogSample{}, false
	}
	defer a.writeMu.Unlock()
	return LogSample{
		Fsync: a.fsync, Epoch: a.epoch, Written: a.written, Bytes: a.written + int64(len(a.pending)),
		RewriteRunning: a.rewriteRunning.Load(), Fault: a.flushErr != nil || a.file == nil,
	}, true
}
