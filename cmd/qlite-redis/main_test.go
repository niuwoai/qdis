package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/api"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

func TestBindFailuresExitNonzero(t *testing.T) {
	const childKey = "QLITE_TEST_BIND_CHILD"
	if os.Getenv(childKey) == "1" {
		main()
		return
	}
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	for _, name := range []string{"REDIS_LISTEN_ADDR", "CONTROL_LISTEN_ADDR"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBindFailuresExitNonzero$")
			cmd.Dir = t.TempDir()
			cmd.Env = []string{childKey + "=1", "GOMAXPROCS=2", "REDIS_LISTEN_ADDR=127.0.0.1:0", "CONTROL_LISTEN_ADDR=127.0.0.1:0", name + "=" + occupied.Addr().String()}
			var exit *exec.ExitError
			if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil {
				t.Fatalf("端口绑定失败应退出 1，实际 %v，超时 %v", err, ctx.Err())
			}
		})
	}
}

func TestPromotionPersistsBeforeEnablingWrites(t *testing.T) {
	wasReplica := redis.ReplicaMode.Swap(true)
	defer redis.ReplicaMode.Store(wasReplica)
	dir := t.TempDir()
	cfg := &config.Config{
		PersistencePath: filepath.Join(dir, "dump.rdb"), AOFPath: filepath.Join(dir, "appendonly.aof"),
		AOFEnabled: true, AOFFsync: persistence.AOFSyncAlways, AOFAutoRewriteBytes: 1 << 20,
	}
	mgr := redis.NewTenantManagerForPersistence(dir)
	defer mgr.Close()
	password := rand.Text()
	if err := mgr.CreateTenant("t", password, 1<<28, 100000, 100000); err != nil {
		t.Fatal(err)
	}
	if err := redis.ReplayCommand(mgr, "t", 0, "SET", []string{"n", "41"}); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	rdb := persistence.NewRDB(cfg.PersistencePath, 1, mgr)
	data := redis.NewServer(ln.Addr().String(), mgr)
	if logger.L == nil {
		logger.Init()
	}
	controlListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	controlKey := rand.Text()
	ctrl := api.NewServer(controlListener.Addr().String(), controlKey, mgr, ln.Addr().String(), cfg.PersistencePath)
	ctrl.SetRDB(rdb)
	controlStopped := make(chan error, 1)
	go func() { controlStopped <- ctrl.Serve(controlListener) }()
	defer func() {
		if err := ctrl.Stop(); err != nil {
			t.Error(err)
		}
		if err := <-controlStopped; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	// 用普通文件作父目录，确保写基线失败，并且不会触及已有数据。
	badFile, err := os.CreateTemp(dir, "blocked")
	if err != nil {
		t.Fatal(err)
	}
	if err := badFile.Close(); err != nil {
		t.Fatal(err)
	}
	badRDB := persistence.NewRDB(filepath.Join(badFile.Name(), "dump.rdb"), 1, mgr)
	if err := promote(cfg, mgr, badRDB, data, ctrl); err == nil || !redis.ReplicaMode.Load() || ctrl.AOF() != nil {
		t.Fatalf("落盘失败不应发布主库，错误 %v", err)
	}
	if err := promote(cfg, mgr, rdb, data, ctrl); err != nil {
		t.Fatal(err)
	}
	aof := ctrl.AOF()
	if aof == nil || redis.ReplicaMode.Load() {
		t.Fatal("成功升主后没有挂载日志或仍在只读模式")
	}
	defer aof.Close()
	if threshold, _, _, _ := aof.AutoRewriteStatus(); threshold != cfg.AOFAutoRewriteBytes {
		t.Fatalf("升主没有继承日志阈值，实际 %d", threshold)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- data.Serve(ln) }()
	defer func() {
		ln.Close()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
		data.Stop()
	}()
	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "AUTH t %s\r\nINCR n\r\n", password); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	for _, want := range []string{"+OK\r\n", ":42\r\n"} {
		if got, err := reader.ReadString('\n'); err != nil || got != want {
			t.Fatalf("升主后协议写入失败，响应 %q，错误 %v", got, err)
		}
	}
	if _, end := aof.Position(); end == 0 {
		t.Fatal("升主后的写入未进入日志")
	}
	// 不重启控制面，新的从库应能直接从提升后的主库取基线和增量。
	followerDir := t.TempDir()
	follower := redis.NewTenantManagerForPersistence(followerDir)
	followerPath := filepath.Join(followerDir, "follower.rdb")
	r := repl.Start("http://"+controlListener.Addr().String(), controlKey, follower, persistence.NewRDB(followerPath, 1, follower), followerPath)
	defer func() {
		r.Stop()
		follower.Close()
		r.ReleaseStorage()
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !r.Snapshot().Synchronized && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !r.Snapshot().Synchronized {
		t.Fatalf("新从库未能同步 %+v", r.Snapshot())
	}
	copyTenant, err := follower.GetTenant("t")
	if err != nil {
		t.Fatal(err)
	}
	if got := copyTenant.GetDB(0).GetStringKeys()["n"]; got != "42" {
		t.Fatalf("新从库计数错误 %q", got)
	}
	// 未做停机快照，直接按启动路径读取文件对，验证增量只应用一次。
	restored := redis.NewTenantManagerForPersistence(t.TempDir())
	defer restored.Close()
	reopened, err := restore(cfg, restored, persistence.NewRDB(cfg.PersistencePath, 1, restored))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	tenant, err := restored.GetTenant("t")
	if err != nil {
		t.Fatal(err)
	}
	if got := tenant.GetDB(0).GetStringKeys()["n"]; got != "42" {
		t.Fatalf("恢复后计数错误 %q", got)
	}
}

func TestSnapshotOnlyPromotionKeepsAOFDisabled(t *testing.T) {
	wasReplica := redis.ReplicaMode.Swap(true)
	defer redis.ReplicaMode.Store(wasReplica)
	dir := t.TempDir()
	mgr := redis.NewTenantManagerForPersistence(dir)
	defer mgr.Close()
	cfg := &config.Config{PersistencePath: filepath.Join(dir, "dump.rdb"), AOFPath: filepath.Join(dir, "log.aof")}
	rdb := persistence.NewRDB(cfg.PersistencePath, 1, mgr)
	ctrl := api.NewServer("127.0.0.1:0", rand.Text(), mgr, "127.0.0.1:0", cfg.PersistencePath)
	ctrl.SetRDB(rdb)
	defer ctrl.Stop()
	if err := promote(cfg, mgr, rdb, redis.NewServer("127.0.0.1:0", mgr), ctrl); err != nil {
		t.Fatal(err)
	}
	defer rdb.Stop()
	if _, err := os.Stat(cfg.PersistencePath); err != nil || redis.ReplicaMode.Load() || ctrl.AOF() != nil {
		t.Fatalf("仅快照模式升主失败，快照状态 %v", err)
	}
	if _, err := os.Stat(cfg.AOFPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("关闭日志时不应创建 AOF，实际 %v", err)
	}
}

func TestReplicaRoleTracksSynchronization(t *testing.T) {
	st := repl.Status{MasterURL: "http://127.0.0.1:16380", MasterPort: 16379, Offset: 111}
	for _, tc := range []struct {
		linked, synced bool
		want           string
	}{
		{false, false, "connect"}, {true, false, "sync"}, {true, true, "connected"}, {false, true, "connect"},
	} {
		st.Linked, st.Synchronized = tc.linked, tc.synced
		got := replicaRole(st)
		if got.Host != "127.0.0.1" || got.Port != 16379 || got.Offset != st.Offset || got.State != tc.want {
			t.Fatalf("角色错误，实际 %+v，期望 %s", got, tc.want)
		}
	}
}
