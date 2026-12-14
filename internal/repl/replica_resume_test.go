package repl

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// fakeMaster 是一个只实现复制协议三个端点的假主节点，
// 用来观察从节点在断流后到底是「带位点续传」还是「重新引导」。
type fakeMaster struct {
	mu sync.Mutex
	// bootstraps 记录引导次数，streamOffsets 记录每次拉流请求带的 offset
	bootstraps    int
	streamOffsets []int64
	// entries 是主节点已产生的 AOF 行（含换行），按字节偏移寻址
	entries []byte
	// dropAfter 让每条流在发够这么多字节后主动断开，模拟网络抖动
	dropAfter int
	epoch     int64
	rdbPath   string
}

func (m *fakeMaster) handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/v1/replication/bootstrap", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.bootstraps++
		epoch := m.epoch
		m.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]any{"epoch": epoch, "offset": 0})
	})

	mux.HandleFunc("/api/v1/rdb/export", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, m.rdbPath)
	})

	mux.HandleFunc("/api/v1/replication/stream", func(w http.ResponseWriter, r *http.Request) {
		var offset int64
		fmt.Sscanf(r.URL.Query().Get("offset"), "%d", &offset)
		m.mu.Lock()
		m.streamOffsets = append(m.streamOffsets, offset)
		data := m.entries
		drop := m.dropAfter
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		if offset >= int64(len(data)) {
			// 已经追平：挂一会儿再断，避免测试里出现忙循环
			time.Sleep(50 * time.Millisecond)
			return
		}
		end := int(offset) + drop
		if end > len(data) {
			end = len(data)
		}
		// 只发到完整行边界，NDJSON 不能发半条
		for end > int(offset) && data[end-1] != '\n' {
			end--
		}
		w.Write(data[offset:end])
		flusher.Flush()
		// 不写完就返回 = 主动断流
	})

	return mux
}

func TestReplicaResumesFromOffsetInsteadOfRebootstrapping(t *testing.T) {
	dir := t.TempDir()

	// 快照里必须带上租户：引导会清空从节点再按快照重建，
	// 快照里没有的租户，后续增量一律「tenant not found」
	masterRDBPath := filepath.Join(dir, "master.rdb")
	masterMgr := redis.NewTenantManager()
	if err := masterMgr.CreateTenant("t", "pw", 1<<28, 100000, 100000); err != nil {
		t.Fatalf("建租户失败: %v", err)
	}
	if err := persistence.NewRDB(masterRDBPath, 0, masterMgr).Dump(); err != nil {
		t.Fatalf("准备主节点快照失败: %v", err)
	}

	replicaMgr := redis.NewTenantManager()

	var payload []byte
	const entryCount = 20
	for i := 0; i < entryCount; i++ {
		line, err := json.Marshal(persistence.AOFEntry{
			Type:       "redis",
			InstanceID: "t",
			DB:         0,
			Command:    "SET",
			Args:       []string{fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)},
		})
		if err != nil {
			t.Fatalf("构造 AOF 行失败: %v", err)
		}
		payload = append(payload, line...)
		payload = append(payload, '\n')
	}

	master := &fakeMaster{
		entries:   payload,
		dropAfter: len(payload) / 5, // 每条流大约只送 1/5，逼出多次重连
		epoch:     7,
		rdbPath:   masterRDBPath,
	}
	srv := httptest.NewServer(master.handler())
	defer srv.Close()

	replicaRDBPath := filepath.Join(dir, "replica.rdb")
	rdb := persistence.NewRDB(replicaRDBPath, 0, replicaMgr)
	r := Start(srv.URL, "tok", replicaMgr, rdb, replicaRDBPath)
	defer r.Stop()

	// 等所有增量应用完（退避从 1s 起，给够时间）
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if r.Snapshot().AppliedTotal >= entryCount {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	st := r.Snapshot()
	if st.Reconnects < 2 || st.LastAppliedAt == "" || st.LagBytes != nil {
		t.Fatalf("旧协议重连、应用时间或未知延迟不符: %+v", st)
	}
	if st.AppliedTotal < entryCount {
		t.Fatalf("增量没应用完：应用 %d/%d 条，重引导 %d 次，最近错误 %q",
			st.AppliedTotal, entryCount, st.Bootstraps, st.LastError)
	}

	master.mu.Lock()
	bootstraps := master.bootstraps
	offsets := append([]int64(nil), master.streamOffsets...)
	master.mu.Unlock()

	// 核心断言：断了很多次流，但只引导过一次。
	// 每次引导都会让主节点 rewrite 一遍 AOF，把抖动当成需要重同步是很贵的。
	if bootstraps != 1 {
		t.Fatalf("断流 %d 次后应只引导 1 次，实际引导 %d 次", len(offsets)-1, bootstraps)
	}
	if len(offsets) < 3 {
		t.Fatalf("测试没造出足够的断流：只发起了 %d 次拉流", len(offsets))
	}
	if offsets[0] != 0 {
		t.Fatalf("首次拉流应从 0 开始，实际 %d", offsets[0])
	}
	// 后续每次重连都必须带着已应用到的位点，而不是从头再来
	for i := 1; i < len(offsets); i++ {
		if offsets[i] < offsets[i-1] {
			t.Fatalf("第 %d 次重连位点回退了：%d → %d，说明在重复拉取已应用的数据",
				i, offsets[i-1], offsets[i])
		}
	}
	if offsets[1] == 0 {
		t.Fatalf("第二次拉流仍从 0 开始，说明没有续传")
	}

	// 数据也要真的落地，不能只是位点走完了
	tenant, err := replicaMgr.GetTenant("t")
	if err != nil {
		t.Fatalf("从节点上租户不见了: %v", err)
	}
	if v := tenant.GetDB(0).GetStringKeys()["k19"]; v != "v19" {
		t.Fatalf("最后一条增量没应用：k19=%q", v)
	}
}

// 恒定应用失败的增量会把从节点推回重同步。每次重同步都让主节点 rewrite
// 一遍 AOF，所以这条路径必须退避——否则一个坏掉的从节点就能把主节点压垮。
func TestReplicaBacksOffWhenResyncMakesNoProgress(t *testing.T) {
	dir := t.TempDir()

	masterRDBPath := filepath.Join(dir, "master.rdb")
	if err := persistence.NewRDB(masterRDBPath, 0, redis.NewTenantManager()).Dump(); err != nil {
		t.Fatalf("准备主节点快照失败: %v", err)
	}

	// 快照里没有租户 nosuch，这条增量必然应用失败
	poison, err := json.Marshal(persistence.AOFEntry{
		Type: "redis", InstanceID: "nosuch", Command: "SET", Args: []string{"k", "v"},
	})
	if err != nil {
		t.Fatalf("构造毒条目失败: %v", err)
	}
	master := &fakeMaster{
		entries:   append(poison, '\n'),
		dropAfter: len(poison) + 1,
		epoch:     1,
		rdbPath:   masterRDBPath,
	}
	srv := httptest.NewServer(master.handler())
	defer srv.Close()

	replicaPath := filepath.Join(dir, "replica.rdb")
	mgr := redis.NewTenantManager()
	r := Start(srv.URL, "tok", mgr, persistence.NewRDB(replicaPath, 0, mgr), replicaPath)
	defer r.Stop()

	time.Sleep(6 * time.Second)

	master.mu.Lock()
	bootstraps := master.bootstraps
	master.mu.Unlock()

	// 退避序列 1+2+4s 在 6 秒里最多放行 4 次左右；给到 8 次余量，
	// 但离「不退避」的成千上万次有数量级的距离
	if bootstraps > 8 {
		t.Fatalf("6 秒内重引导 %d 次，退避没有生效", bootstraps)
	}
	if bootstraps == 0 {
		t.Fatal("一次都没引导，测试没有真正跑起来")
	}
}
