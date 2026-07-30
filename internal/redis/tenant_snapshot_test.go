package redis

import (
	"errors"
	"strconv"
	"sync"
	"testing"
)

func TestTenantManagerIndexTracksMutations(t *testing.T) {
	manager := NewTenantManager()
	defer manager.Close()

	if err := manager.CreateTenant("tenant", "p", 1<<20, 10, 10); err != nil {
		t.Fatal(err)
	}
	created, err := manager.GetTenant("tenant")
	if err != nil {
		t.Fatal(err)
	}

	replacement := NewTenantStore("tenant", "new-password", 2<<20, 20, 20)
	manager.SetTenant(replacement)
	got, err := manager.GetTenant("tenant")
	if err != nil {
		t.Fatal(err)
	}
	if got != replacement || got == created {
		t.Fatal("SetTenant 后数据面索引未切换到新租户")
	}

	if err := manager.DeleteTenant("tenant"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.GetTenant("tenant"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("DeleteTenant 后 GetTenant 错误 = %v，期望 ErrTenantNotFound", err)
	}
}

func TestTenantManagerIndexConcurrentReadAndPublish(t *testing.T) {
	manager := NewTenantManager()
	defer manager.Close()

	const readers = 16
	const mutations = 100
	var wg sync.WaitGroup
	start := make(chan struct{})

	wg.Add(readers)
	for reader := 0; reader < readers; reader++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < mutations*4; i++ {
				id := "tenant-" + strconv.Itoa(i%4)
				tenant, err := manager.GetTenant(id)
				if err != nil && !errors.Is(err, ErrTenantNotFound) {
					t.Errorf("GetTenant(%q): %v", id, err)
					return
				}
				if err == nil && (tenant == nil || tenant.InstanceID != id) {
					t.Errorf("GetTenant(%q) 返回错误租户 %#v", id, tenant)
					return
				}
			}
		}()
	}

	close(start)
	for i := 0; i < mutations; i++ {
		id := "tenant-" + strconv.Itoa(i%4)
		err := manager.CreateTenant(id, "p", 1<<20, 0, 0)
		if err != nil && !errors.Is(err, ErrTenantExists) {
			t.Fatal(err)
		}
		if err == nil {
			if err := manager.DeleteTenant(id); err != nil {
				t.Fatal(err)
			}
		}
	}
	wg.Wait()
}
