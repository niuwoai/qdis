package redis

import "testing"

func TestExpireWithNonPositiveTTLDeletesKey(t *testing.T) {
	tenant := NewTenantStore("tenant-a", "secret", 1024, 100, 100)
	db := tenant.GetDB(0)
	conn := &mockConn{}
	s := NewServer(":0", NewTenantManager())

	s.cmdSet(conn, tenant, db, []string{"volatile", "value"})
	s.cmdExpire(conn, db, []string{"volatile", "0"})

	if len(conn.ints) == 0 || conn.ints[len(conn.ints)-1] != 1 {
		t.Fatalf("EXPIRE response = %v, want trailing 1", conn.ints)
	}
	if got := db.GetKeyCount(); got != 0 {
		t.Fatalf("key count = %d, want 0 after EXPIRE key 0", got)
	}
	if got := tenant.GetUsedBytes(); got != 0 {
		t.Fatalf("used bytes = %d, want 0 after EXPIRE key 0", got)
	}
}
