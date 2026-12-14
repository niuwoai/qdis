package redis

import "sync/atomic"

// RoleStatus 由进程注入，避免协议层反向依赖复制和持久化包。
type RoleStatus struct {
	Host   string
	Port   int
	State  string
	Offset int64
}

// 角色和 ReplicaMode 一样是进程级状态。一次查询只使用同一次角色读数。
var roleStatus atomic.Pointer[func(bool) RoleStatus]

func SetRoleStatus(fn func(isReplica bool) RoleStatus) {
	if fn == nil {
		roleStatus.Store(nil)
		return
	}
	roleStatus.Store(&fn)
}
