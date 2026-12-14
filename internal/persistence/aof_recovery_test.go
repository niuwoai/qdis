package persistence

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"qlite-redis/internal/redis"
)

func newAOFTestManager(t *testing.T) *redis.TenantManager {
	t.Helper()
	manager := redis.NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(manager.Close)
	return manager
}

func TestAOFRepairedTailSurvivesAppendRestartAndRewrite(t *testing.T) {
	const create = `{"type":"tenant_create","instance_id":"t","memory_limit_bytes":1048576}`
	const incr = `{"type":"redis","instance_id":"t","command":"INCR","args":["counter"]}`
	const prefix = "\n" + create + "\r\n" + incr + "\n"
	for _, tc := range []struct {
		name   string
		tail   string
		count  int
		backup bool
	}{
		{"torn", `  {"type":"redis","instance_id":"t","command":"INCR","args":["counter"`, 1, true},
		{"missing newline", incr, 2, false},
		{"blank line", "  \r", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "appendonly.aof")
			rdbPath := filepath.Join(dir, "dump.rdb")
			if err := os.WriteFile(path, []byte(prefix+tc.tail), 0600); err != nil {
				t.Fatal(err)
			}
			var previousEpoch int64
			for restart := 0; restart < 3; restart++ {
				manager := newAOFTestManager(t)
				rdb := NewRDB(rdbPath, 0, manager)
				if err := rdb.Load(); err != nil {
					t.Fatal(err)
				}
				aof := NewAOF(path, AOFSyncAlways, manager)
				if err := aof.Replay(); err != nil {
					t.Fatalf("第 %d 次重启失败: %v", restart+1, err)
				}
				if got := liveStringValue(t, manager, "t", "counter"); got != strconv.Itoa(tc.count+restart) {
					t.Fatalf("第 %d 次重启后的计数为 %s", restart+1, got)
				}
				if err := aof.Open(); err != nil {
					t.Fatal(err)
				}
				epoch, offset := aof.Position()
				if epoch <= 0 || epoch == previousEpoch {
					t.Fatal("重启后必须分配新的正世代号")
				}
				if restart == 0 {
					want := prefix
					if !tc.backup {
						want += tc.tail + "\n"
					}
					got, err := os.ReadFile(path)
					if err != nil || string(got) != want || offset != int64(len(want)) {
						t.Fatalf("修整后的内容或复制位点不正确，offset=%d, err=%v", offset, err)
					}
				}
				if restart == 1 {
					if err := aof.Rewrite(rdb); err != nil {
						t.Fatal(err)
					}
				}
				if restart < 2 {
					if err := aof.AppendRedis("t", 0, "INCR", []string{"counter"}); err != nil {
						t.Fatal(err)
					}
				}
				previousEpoch, _ = aof.Position()
				if err := aof.Close(); err != nil {
					t.Fatal(err)
				}
			}
			backups, err := filepath.Glob(path + ".torn-*")
			if err != nil || (!tc.backup && len(backups) != 0) || (tc.backup && len(backups) != 1) {
				t.Fatalf("残尾副本数量不正确: %d, err=%v", len(backups), err)
			}
			if tc.backup {
				data, err := os.ReadFile(backups[0])
				if err != nil || string(data) != tc.tail {
					t.Fatalf("残尾副本未保留原始字节: %v", err)
				}
				st, err := os.Stat(backups[0])
				if err != nil || st.Mode().Perm()&0077 != 0 {
					t.Fatalf("残尾副本权限不正确: %v", err)
				}
			}
		})
	}
}

func TestAOFReplayDoesNotTruncateCorruption(t *testing.T) {
	for _, data := range []string{
		"{bad}\n{\"type\":",
		`{"version":2,"type":"redis","args_b64":["!"]}`,
		`{"version":99,"type":"tenant_delete"}`,
		`{"type":"unknown"}`,
		`{bad}`,
	} {
		path := filepath.Join(t.TempDir(), "appendonly.aof")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if err := NewAOF(path, AOFSyncAlways, newAOFTestManager(t)).Replay(); err == nil {
			t.Fatal("重放接受了损坏的记录")
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != data {
			t.Fatalf("错误地修改了损坏的日志: %v", err)
		}
	}
}

func TestAOFOpenRepairsBeforeDirectAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	if err := os.WriteFile(path, []byte(`{"type":"redis","args":[`), 0600); err != nil {
		t.Fatal(err)
	}
	aof := NewAOF(path, AOFSyncAlways, newAOFTestManager(t))
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendTenantCreate("t", "", 4096, 10, 10); err != nil {
		t.Fatal(err)
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	if err := NewAOF(path, AOFSyncAlways, newAOFTestManager(t)).Replay(); err != nil {
		t.Fatal(err)
	}
}

func TestAOFBinaryArgsAcrossRestartRewriteAndReplication(t *testing.T) {
	const key = "\xff\x00key\r\n"
	const value = "\x00\xff\x80A"
	for _, mode := range []redis.StorageMode{redis.StorageModeMemory, redis.StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "appendonly.aof")
			rdbPath := filepath.Join(dir, "dump.rdb")
			source := newAOFTestManager(t)
			aof := NewAOF(path, AOFSyncAlways, source)
			if err := aof.Open(); err != nil {
				t.Fatal(err)
			}
			defer aof.Close()
			aof.Lock()
			err := aof.AppendTenantCreateWithPolicyLocked("t", "", 1<<20, 100, 100, mode, redis.EvictAllKeysLRU)
			aof.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if err := aof.AppendRedis("t", 3, "SET", []string{key, value}); err != nil {
				t.Fatal(err)
			}
			assertData := func(manager *redis.TenantManager) {
				t.Helper()
				tenant, err := manager.GetTenant("t")
				if err != nil {
					t.Fatal(err)
				}
				if tenant.EvictionPolicy() != redis.EvictAllKeysLRU || tenant.StorageMode() != mode {
					t.Fatal("租户配置在恢复后改变")
				}
				tenant.RLock()
				defer tenant.RUnlock()
				if got := tenant.GetDBForPersistence(3).GetStringKeys()[key]; got != value {
					t.Fatalf("二进制键或值改变，取得 %d 字节", len(got))
				}
			}
			restored := newAOFTestManager(t)
			if err := NewAOF(path, AOFSyncAlways, restored).Replay(); err != nil {
				t.Fatal(err)
			}
			assertData(restored)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			replica := newAOFTestManager(t)
			for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
				var entry AOFEntry
				if err := json.Unmarshal(line, &entry); err != nil {
					t.Fatal(err)
				}
				if err := ApplyEntry(replica, entry); err != nil {
					t.Fatal(err)
				}
			}
			assertData(replica)
			if err := aof.Rewrite(NewRDB(rdbPath, 0, source)); err != nil {
				t.Fatal(err)
			}
			folded := newAOFTestManager(t)
			if err := NewRDB(rdbPath, 0, folded).Load(); err != nil {
				t.Fatal(err)
			}
			assertData(folded)
		})
	}
}

func TestAOFReplayExceedsFormerScannerLimit(t *testing.T) {
	const size = 32 << 20
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	aof := NewAOF(path, AOFSyncAlways, newAOFTestManager(t))
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendTenantCreate("t", "", size*2, 100, 100); err != nil {
		t.Fatal(err)
	}
	value := strings.Repeat("x", size)
	if err := aof.AppendRedis("t", 0, "SET", []string{"large", value}); err != nil {
		t.Fatal(err)
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	restored := newAOFTestManager(t)
	if err := NewAOF(path, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
	if got := liveStringValue(t, restored, "t", "large"); got != value {
		t.Fatalf("超长行回放后值长 %d，应为 %d", len(got), size)
	}
}
