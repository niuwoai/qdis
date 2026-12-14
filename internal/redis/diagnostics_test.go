package redis

import "testing"

func TestSampleTenantsMissingData(t *testing.T) {
	m := NewTenantManagerForPersistence(t.TempDir())
	defer m.Close()
	store := m.NewTenantForPersistence("sample", "", 1024, 0, 0)
	store.usedBytes = 99
	store.evictedKeys.Store(4)
	m.SetTenant(store)
	used, calls, evicted := m.SampleTenants(t.Context())
	if used == nil || *used != 99 || calls != nil || evicted == nil || *evicted != 4 {
		t.Fatal("wrong totals or false zero QPS")
	}
	store.Lock()
	defer store.Unlock()
	if used, _, _ := m.SampleTenants(t.Context()); used != nil {
		t.Fatal("busy tenant must not be counted as zero")
	}
}
