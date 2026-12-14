package redis

import (
	"slices"
	"testing"
)

func TestRoleReportsRealConnectionAndOffset(t *testing.T) {
	wasReplica := ReplicaMode.Swap(true)
	defer ReplicaMode.Store(wasReplica)
	defer SetRoleStatus(nil)
	sess := newTxSession(t, newTxManager(t), "t")
	if got := sess.send("ROLE").items; !slices.Contains(got, "connect") {
		t.Fatalf("未建立复制不能宣告 connected，实际 %v", got)
	}
	SetRoleStatus(func(replica bool) RoleStatus {
		if replica {
			return RoleStatus{Host: "127.0.0.1", Port: 16379, State: "connected", Offset: 1 << 34}
		}
		return RoleStatus{Offset: 555}
	})
	if got := sess.send("ROLE").items; !slices.Equal(got, []string{"*5", "slave", "127.0.0.1", "16379", "connected", "17179869184"}) {
		t.Fatalf("从库角色错误 %v", got)
	}
	ReplicaMode.Store(false)
	if got := sess.send("ROLE").items; !slices.Equal(got, []string{"*3", "master", "555", "*0"}) {
		t.Fatalf("主库角色错误 %v", got)
	}
	if len(sess.send("ROLE", "extra").errs) == 0 {
		t.Fatal("ROLE 多参数应报错")
	}
}
