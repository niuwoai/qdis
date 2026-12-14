package repl

import "errors"

// SourceID 区分进程重启或换主后恰好相同的 AOF 世代。位点只在同一来源、同一世代内可比。
const (
	SourceHeader = "X-QLite-Replication-Source"
	EpochHeader  = "X-QLite-Replication-Epoch"
	// 流打开时主库已经落到文件的字节数。追平该位置之前不能接管。
	EndHeader = "X-QLite-Replication-End"
	// 通过响应尾字段区分主动世代切换和普通网络中断。
	ResyncTrailer = "X-QLite-Replication-Resync"
)

var ErrNotSynchronized = errors.New("replica has no verified, synchronized baseline")
