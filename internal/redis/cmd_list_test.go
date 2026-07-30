package redis

import "testing"

func TestLPushPreservesRedisOrder(t *testing.T) {
	tenant := NewTenantStore("tenant-a", "secret", 1024, 100, 100)
	db := tenant.GetDB(0)
	conn := &mockConn{}
	s := NewServer(":0", NewTenantManager())

	s.cmdLPush(conn, tenant, db, []string{"items", "a", "b", "c"})

	tenant.RLock()
	defer tenant.RUnlock()
	got := mustList(db, "items").ToSlice()
	want := []string{"c", "b", "a"}
	if len(got) != len(want) {
		t.Fatalf("list length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("list[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
