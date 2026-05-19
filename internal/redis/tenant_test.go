package redis

import "testing"

func TestTenantPasswordUpdateRejectsOldPassword(t *testing.T) {
	tenant := NewTenantStore("tenant-a", "old-secret", 1024, 10, 5)
	if !tenant.CheckPassword("old-secret") {
		t.Fatal("CheckPassword() rejected initial password")
	}

	tenant.SetPassword("new-secret")

	if tenant.CheckPassword("old-secret") {
		t.Fatal("CheckPassword() accepted stale password after SetPassword")
	}
	if !tenant.CheckPassword("new-secret") {
		t.Fatal("CheckPassword() rejected updated password")
	}
}
