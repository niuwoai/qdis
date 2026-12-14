package persistence

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openAOFForFailureTest(t *testing.T, mode string) *AOF {
	t.Helper()
	aof := NewAOF(filepath.Join(t.TempDir(), "appendonly.aof"), mode, newAOFTestManager(t))
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = aof.Close() })
	if err := aof.HealthError(); err != nil {
		t.Fatalf("新日志不应有故障: %v", err)
	}
	return aof
}

// 只读临时文件可模拟写入失败；管道可成功写入但不支持文件同步。
func injectAOFFile(t *testing.T, aof *AOF, failSync bool) <-chan struct{} {
	t.Helper()
	var f *os.File
	var err error
	if failSync {
		var reader *os.File
		reader, f, err = os.Pipe()
		if err == nil {
			t.Cleanup(func() { _ = reader.Close() })
		}
	} else {
		f, err = os.Open(aof.Path())
	}
	if err != nil {
		t.Fatal(err)
	}
	aof.writeMu.Lock()
	defer aof.writeMu.Unlock()
	if err := aof.file.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	aof.file = f
	return aof.notify
}

func assertAOFFault(t *testing.T, aof *AOF, stage string) {
	t.Helper()
	fault := aof.HealthError()
	if fault == nil || !strings.Contains(fault.Error(), stage) {
		t.Fatalf("应保留 %s 故障，实际为 %v", stage, fault)
	}
	if err := aof.AppendRedis("t", 0, "SET", []string{"k", "again"}); !errors.Is(err, fault) {
		t.Fatalf("后续追加没有返回首次故障: %v", err)
	}
	if err := aof.AppendTenantDelete("t"); !errors.Is(err, fault) {
		t.Fatalf("租户变更没有返回首次故障: %v", err)
	}
	if err := aof.Sync(); !errors.Is(err, fault) {
		t.Fatalf("同步没有返回首次故障: %v", err)
	}
	if epoch, offset := aof.Position(); epoch != 0 || offset != 0 {
		t.Fatalf("故障后发布了复制位点 (%d, %d)", epoch, offset)
	}
	if err := aof.Close(); !errors.Is(err, fault) {
		t.Fatalf("关闭时丢失了首次故障: %v", err)
	}
	if err := aof.HealthError(); !errors.Is(err, fault) {
		t.Fatalf("关闭后丢失了首次故障: %v", err)
	}
	if err := aof.Open(); !errors.Is(err, fault) {
		t.Fatalf("原实例不应带故障重开: %v", err)
	}
}

func TestAOFAlwaysWriteAndSyncFailuresAreSticky(t *testing.T) {
	for _, tc := range []struct {
		stage string
		sync  bool
	}{
		{"write AOF batch", false},
		{"sync AOF", true},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			aof := openAOFForFailureTest(t, AOFSyncAlways)
			injectAOFFile(t, aof, tc.sync)
			if err := aof.AppendRedis("t", 0, "INCR", []string{"k"}); err == nil || !errors.Is(err, aof.HealthError()) {
				t.Fatalf("同步模式没有立即报错: %v", err)
			}
			assertAOFFault(t, aof, tc.stage)
		})
	}
}

func TestAOFBackgroundFaultIsSticky(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		stage string
		sync  bool
	}{
		{AOFSyncNo, "write AOF batch", false},
		{AOFSyncEverySec, "write AOF batch", false},
		{AOFSyncEverySec, "sync AOF", true},
	} {
		t.Run(tc.mode+"/"+tc.stage, func(t *testing.T) {
			aof := openAOFForFailureTest(t, tc.mode)
			changed := injectAOFFile(t, aof, tc.sync)
			if tc.sync {
				aof.ticker.Reset(time.Millisecond)
			} else if err := aof.AppendRedis("t", 0, "INCR", []string{"k"}); err != nil {
				t.Fatalf("组提交未接收首条记录: %v", err)
			}
			select {
			case <-changed:
			case <-time.After(5 * time.Second):
				t.Fatal("后台故障未唤醒等待者")
			}
			assertAOFFault(t, aof, tc.stage)
		})
	}
}

func TestAOFCloseReturnsFlushSyncAndCloseErrors(t *testing.T) {
	for _, stage := range []string{"flush", "sync", "close"} {
		t.Run(stage, func(t *testing.T) {
			aof := openAOFForFailureTest(t, AOFSyncNo)
			want := "write AOF batch"
			switch stage {
			case "flush":
				injectAOFFile(t, aof, false)
				// 不发 flushCh，确保是 Close 负责最后一次刷出。
				aof.writeMu.Lock()
				aof.pending = []byte("{}\n")
				aof.writeMu.Unlock()
			case "sync":
				injectAOFFile(t, aof, true)
				want = "sync AOF on close"
			case "close":
				if err := aof.file.Close(); err != nil {
					t.Fatal(err)
				}
				want = "close AOF:"
			}
			err := aof.Close()
			if err == nil || !strings.Contains(err.Error(), want) || !errors.Is(err, aof.HealthError()) {
				t.Fatalf("Close 丢失 %s 错误: %v", stage, err)
			}
			if stage == "close" && !strings.Contains(err.Error(), "sync AOF on close") {
				t.Fatal("关闭错误覆盖了同步失败")
			}
		})
	}
}
