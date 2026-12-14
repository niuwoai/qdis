// Package repl 负责副本的全量引导、按位点续传和世代切换。
package repl

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// Replica 的复制线程是唯一的数据写入方。状态接口只读取同一时刻的快照。
type Replica struct {
	masterURL string
	token     string
	manager   *redis.TenantManager
	rdbPath   string
	client    *http.Client
	cancel    context.CancelFunc
	done      chan struct{}

	mu        sync.RWMutex
	status    Status
	startedAt time.Time
	appliedAt time.Time

	// 以下字段只由复制线程访问。首轮追赶结束前，增量也在临时管理器上应用。
	pair         *persistence.ReplicaPair
	staged       *redis.TenantManager
	resumeExpiry func()
	cleanStaged  func() error
	cleanActive  func() error
	sourceID     string
	end          int64
}

// Status 中 Synchronized 表示有经过校验且追平已知位点的基线。
// 普通断线只改变 Linked，不自动否定已同步完成的本地数据。
type Status struct {
	KnownEnd      int64  `json:"known_end"`
	LagBytes      *int64 `json:"known_lag_bytes"`
	LastAppliedAt string `json:"last_applied_at,omitempty"`
	Reconnects    int64  `json:"reconnects"`
	MasterURL     string `json:"master_url"`
	MasterPort    int    `json:"master_redis_port,omitempty"`
	SourceID      string `json:"source_id,omitempty"`
	Linked        bool   `json:"linked"`
	Synchronized  bool   `json:"synchronized"`
	Epoch         int64  `json:"epoch"`
	Offset        int64  `json:"offset"`
	AppliedTotal  int64  `json:"applied_total"`
	Bootstraps    int64  `json:"bootstraps"`
	IdleSeconds   int64  `json:"idle_seconds"`
	UptimeSeconds int64  `json:"uptime_seconds"`
	LastError     string `json:"last_error,omitempty"`
}

func (r *Replica) Snapshot() Status {
	r.mu.RLock()
	defer r.mu.RUnlock()
	st := r.status
	if st.SourceID != "" {
		lag := max(st.KnownEnd-st.Offset, 0)
		st.LagBytes = &lag
	}
	st.UptimeSeconds = int64(time.Since(r.startedAt).Seconds())
	if !r.appliedAt.IsZero() {
		st.LastAppliedAt = r.appliedAt.UTC().Format(time.RFC3339Nano)
		st.IdleSeconds = int64(time.Since(r.appliedAt).Seconds())
	}
	return st
}

// Start 启动复制循环。从库不能覆盖本地持久化文件对，由升主流程统一落地。
func Start(masterURL, token string, manager *redis.TenantManager, rdb *persistence.RDB, rdbPath string) *Replica {
	ctx, cancel := context.WithCancel(context.Background())
	if rdb != nil {
		rdbPath = rdb.Path()
	}
	r := &Replica{
		masterURL: strings.TrimRight(masterURL, "/"),
		token:     token,
		manager:   manager,
		rdbPath:   rdbPath,
		client: &http.Client{Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ResponseHeaderTimeout: 5 * time.Minute,
		}},
		cancel:    cancel,
		done:      make(chan struct{}),
		startedAt: time.Now(),
	}
	if u, err := url.Parse(masterURL); err == nil {
		r.status.MasterURL = u.Scheme + "://" + u.Host
	}
	go r.run(ctx)
	return r
}

// Stop 停止复制循环并等待退出。停机与升主均可重复调用。
func (r *Replica) Stop() {
	r.cancel()
	<-r.done
}

// StopForPromotion 先检查再停流，避免一次过早的提升请求破坏正在进行的引导。
// 等复制线程完全退出后再次检查，覆盖取消与最后一条增量失败或世代失效的竞态。
func (r *Replica) StopForPromotion() error {
	if !r.Snapshot().Synchronized {
		return ErrNotSynchronized
	}
	r.Stop()
	if !r.Snapshot().Synchronized || r.manager.StorageError() != nil {
		return ErrNotSynchronized
	}
	return nil
}

// ReleaseStorage 在复制线程退出、在线管理器关闭后释放本进程的临时磁盘目录。
func (r *Replica) ReleaseStorage() {
	cleanup(r.cleanActive)
}

func (r *Replica) Position() (int64, int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.status.Epoch, r.status.Offset
}

func (r *Replica) run(ctx context.Context) {
	defer close(r.done)
	defer r.client.CloseIdleConnections()
	defer r.discardStaged()
	var epoch, offset int64
	hasBaseline := false
	backoff := time.Second
	for ctx.Err() == nil {
		var err error
		if !hasBaseline {
			epoch, offset, err = r.bootstrap(ctx)
			hasBaseline = err == nil
		}
		before := offset
		if hasBaseline {
			offset, err = r.follow(ctx, epoch, offset)
		}
		if errors.Is(err, errResync) {
			hasBaseline = false
			r.discardStaged()
		}
		r.mu.Lock()
		r.status.Linked = false
		if !hasBaseline {
			r.status.Synchronized = false
		}
		if ctx.Err() == nil && err != nil {
			r.status.LastError = err.Error()
		}
		r.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		// 只在有效续传有进展时重置退避，避免固定坏记录触发反复全量引导。
		if hasBaseline && offset > before {
			backoff = time.Second
		}
		logger.Warn("replication interrupted", "error", err, "epoch", epoch, "offset", offset, "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			r.mu.Lock()
			r.status.Reconnects++
			r.mu.Unlock()
			backoff = min(2*backoff, 30*time.Second)
		}
	}
}

func cleanup(fn func() error) {
	if fn != nil {
		if err := fn(); err != nil {
			logger.Warn("replica staging cleanup failed", "error", err)
		}
	}
}

func (r *Replica) discardStaged() {
	if r.staged != nil {
		r.resumeExpiry()
		r.staged.Close()
		r.staged = nil
		cleanup(r.cleanStaged)
	}
}

// install 在初始追赶完成时一次切换视图，不会把半份快照或未追平的状态暴露给读请求。
func (r *Replica) install() error {
	if r.staged == nil {
		return nil
	}
	if err := r.staged.StorageError(); err != nil {
		return fmt.Errorf("staged replica storage: %w", errResync)
	}
	r.resumeExpiry()
	r.manager.InstallReplicaSnapshot(r.staged)
	r.staged.Close()
	r.staged = nil
	cleanup(r.cleanActive)
	r.cleanActive = r.cleanStaged
	return nil
}

func (r *Replica) bootstrap(ctx context.Context) (int64, int64, error) {
	var pos struct {
		Bound     bool   `json:"bound_snapshot"`
		SourceID  string `json:"source_id"`
		RedisPort int    `json:"redis_port"`
		Epoch     *int64 `json:"epoch"`
		Offset    *int64 `json:"offset"`
	}
	resp, err := r.request(ctx, http.MethodPost, "/api/v1/replication/bootstrap", "")
	if err != nil {
		return 0, 0, err
	}
	err = json.NewDecoder(resp.Body).Decode(&pos)
	resp.Body.Close()
	if err != nil || pos.Epoch == nil || *pos.Epoch < 0 || pos.Offset == nil || *pos.Offset != 0 {
		return 0, 0, errors.New("invalid replication bootstrap position")
	}
	// 带源身份的协议必须绑定快照。不能因为首行或绑定标志缺失而降级为可升主状态。
	if pos.Bound != (pos.SourceID != "") {
		return 0, 0, errors.New("inconsistent replication snapshot binding")
	}
	r.sourceID, r.end = pos.SourceID, 0
	path := fmt.Sprintf("/api/v1/rdb/export?epoch=%d", *pos.Epoch)
	resp, err = r.request(ctx, http.MethodGet, path, r.sourceID)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.Header.Get("X-RDB-Backup") != "" || !r.validPosition(resp, *pos.Epoch, 0) {
		return 0, 0, errResync
	}
	if pos.Bound && r.end == 0 {
		return 0, 0, errResync
	}
	if err := r.stageSnapshot(resp.Body, pos.Bound); err != nil {
		r.discardStaged()
		return 0, 0, fmt.Errorf("stage replication snapshot: %w", err)
	}
	r.mu.Lock()
	r.status.SourceID, r.status.MasterPort = pos.SourceID, pos.RedisPort
	r.status.Epoch, r.status.Offset = *pos.Epoch, 0
	r.status.KnownEnd = r.end
	r.appliedAt = time.Time{}
	r.status.Bootstraps++
	r.mu.Unlock()
	return *pos.Epoch, 0, nil
}

func (r *Replica) stageSnapshot(body io.Reader, bound bool) error {
	dir := filepath.Dir(r.rdbPath)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	// 唯一文件名保证加载失败不会误用本地旧 RDB 的 .bak。
	f, err := os.CreateTemp(dir, ".replica-*.rdb")
	if err != nil {
		return err
	}
	defer cleanup(func() error { return os.Remove(f.Name()) })
	n, copyErr := io.Copy(f, body)
	if err := errors.Join(copyErr, f.Close()); err != nil {
		return err
	}
	if n == 0 {
		return io.ErrUnexpectedEOF
	}
	r.staged, r.cleanStaged = r.manager.NewReplicaSnapshot()
	r.resumeExpiry = r.staged.PauseExpiration()
	rdb := persistence.NewRDB(f.Name(), 0, r.staged)
	r.pair = nil
	if bound {
		r.pair, err = rdb.LoadReplicaBaseline()
	} else {
		err = rdb.Load()
	}
	if err != nil {
		return fmt.Errorf("load replication snapshot: %w", err)
	}
	return r.staged.StorageError()
}

var errResync = errors.New("replication state invalid, full resync required")

func (r *Replica) validPosition(resp *http.Response, epoch, offset int64) bool {
	// 旧主没有身份或追赶边界，允许继续读取，但不能宣告就绪或提升。
	if r.sourceID == "" {
		r.end = offset
		return resp.Header.Get(SourceHeader) == ""
	}
	end, err := strconv.ParseInt(resp.Header.Get(EndHeader), 10, 64)
	if err != nil || end < offset || end < r.end || resp.Header.Get(SourceHeader) != r.sourceID ||
		resp.Header.Get(EpochHeader) != strconv.FormatInt(epoch, 10) {
		return false
	}
	r.end = end
	return true
}

// follow 只在完整记录应用成功后推进字节位点，半条记录由下次续传重新发送。
func (r *Replica) follow(ctx context.Context, epoch, offset int64) (int64, error) {
	path := fmt.Sprintf("/api/v1/replication/stream?epoch=%d&offset=%d", epoch, offset)
	resp, err := r.request(ctx, http.MethodGet, path, r.sourceID)
	if err != nil {
		return offset, err
	}
	defer resp.Body.Close()
	if !r.validPosition(resp, epoch, offset) {
		return offset, errResync
	}
	if offset == r.end {
		if err := r.install(); err != nil {
			return offset, err
		}
	}
	r.mu.Lock()
	r.status.KnownEnd = r.end
	r.status.Linked, r.status.LastError = true, ""
	r.status.Synchronized = r.sourceID != "" && offset == r.end
	r.mu.Unlock()

	reader := bufio.NewReaderSize(resp.Body, 256*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if errors.Is(err, io.EOF) && resp.Trailer.Get(ResyncTrailer) == "1" {
				return offset, errResync
			}
			if len(line) != 0 {
				// 已见部分字节，下次打开流时主库不能退回到记录起点。
				r.end = max(r.end, offset+int64(len(line))+1)
				r.mu.Lock()
				r.status.KnownEnd = r.end
				r.status.Synchronized = false
				r.mu.Unlock()
			}
			return offset, err
		}
		next := offset + int64(len(line))
		if offset < r.end && next > r.end {
			return offset, errResync
		}
		header := false
		if r.pair != nil {
			header, err = r.pair.Accept(line, r.end)
			if err != nil {
				return offset, fmt.Errorf("verify replication generation at %d: %w", offset, errResync)
			}
		}
		if !header {
			var entry persistence.AOFEntry
			if err := json.Unmarshal(line, &entry); err != nil {
				return offset, fmt.Errorf("invalid record at offset %d: %w", offset, errResync)
			}
			manager := r.manager
			if r.staged != nil {
				manager = r.staged
			}
			if err := persistence.ApplyEntry(manager, entry); err != nil {
				return offset, fmt.Errorf("cannot apply record at offset %d: %w", offset, errResync)
			}
		}
		offset = next
		if offset == r.end {
			if err := r.install(); err != nil {
				return offset, err
			}
		}
		r.mu.Lock()
		r.status.KnownEnd = max(r.end, offset)
		r.status.Offset = offset
		if !header {
			r.status.AppliedTotal++
			r.appliedAt = time.Now()
		}
		r.status.Synchronized = r.sourceID != "" && offset >= r.end
		r.mu.Unlock()
	}
}

func (r *Replica) request(ctx context.Context, method, path, sourceID string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.masterURL+path, nil)
	if err != nil {
		return nil, errors.New("invalid replication URL")
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	if sourceID != "" {
		req.Header.Set(SourceHeader, sourceID)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: cannot connect to replication source", path)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		if resp.StatusCode == http.StatusConflict {
			return nil, errResync
		}
		return nil, fmt.Errorf("%s: HTTP %d", path, resp.StatusCode)
	}
	return resp, nil
}
