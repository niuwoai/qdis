package persistence

import (
	"bytes"
	"os"
	"testing"
)

func TestReplicaPairVerifiesSnapshotAndInheritedRecords(t *testing.T) {
	p := pairTestPaths(t)
	manager := pairTestManager(t)
	a := NewAOF(p.aof, AOFSyncAlways, manager)
	requirePairOK(t, a.Open())
	requirePairOK(t, a.AppendTenantCreate("tenant-a", "", 1<<20, 100, 100))
	a.rewriteBoundaryHook = func() {
		for _, value := range []string{"one", "two"} {
			requirePairOK(t, a.AppendRedis("tenant-a", 0, "SET", []string{"k", value}))
		}
	}
	requirePairOK(t, a.Rewrite(NewRDB(p.rdb, 1, manager)))
	requirePairOK(t, a.AppendRedis("tenant-a", 0, "DEL", []string{"k"}))
	requirePairOK(t, a.Close())
	data := pairTestFile(t, p.aof)
	records := bytes.SplitAfter(data, []byte{'\n'})
	if len(records) != 5 || len(records[0]) != aofBaseBytes {
		t.Fatal("expected generation, two inherited records, one new command")
	}
	end := int64(len(data))
	for _, tc := range []struct {
		name string
		bad  int
		end  int64
	}{
		{"valid including new command", -1, end},
		{"damaged header", 0, end},
		{"missing inherited bytes", 0, int64(aofBaseBytes)},
		{"corrupt inherited segment", 2, end},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pair, err := NewRDB(p.rdb, 1, pairTestManager(t)).LoadReplicaBaseline()
			requirePairOK(t, err)
			for i, line := range records[:4] {
				if tc.bad == i && tc.end == end {
					line = bytes.Clone(line)
					line[len(line)-2] ^= 1
				}
				header, err := pair.Accept(line, tc.end)
				if tc.bad == i {
					if err == nil {
						t.Fatal("accepted damaged replication history")
					}
					return
				}
				requirePairOK(t, err)
				if header != (i == 0) {
					t.Fatalf("misidentified record %d", i)
				}
			}
		})
	}
	// 同样的数据重新生成的快照也不得与旧世代混用。
	other := pairTestPaths(t)
	requirePairOK(t, NewRDB(other.rdb, 1, manager).PreparePromotion(other.aof))
	pair, err := NewRDB(other.rdb, 1, pairTestManager(t)).LoadReplicaBaseline()
	requirePairOK(t, err)
	if _, err := pair.Accept(records[0], end); err == nil {
		t.Fatal("accepted unrelated snapshot")
	}
	snapshot := pairTestFile(t, p.rdb)
	requirePairOK(t, os.WriteFile(p.rdb, snapshot[:len(snapshot)-1], 0600))
	if _, err := NewRDB(p.rdb, 1, pairTestManager(t)).LoadReplicaBaseline(); err == nil {
		t.Fatal("accepted truncated snapshot")
	}
}

func TestRDBStopReportsFailure(t *testing.T) {
	paths := pairTestPaths(t)
	requirePairOK(t, os.Mkdir(paths.rdb+".tmp", 0700))
	rdb := NewRDB(paths.rdb, 1, pairTestManager(t))
	rdb.Start()
	if rdb.Stop() == nil || rdb.Stop() == nil {
		t.Fatal("lost final dump error")
	}
}
