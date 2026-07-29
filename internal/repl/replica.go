// Package repl 实现从节点侧的复制客户端：
// 引导（全量快照）→ 拉流（AOF 增量）→ 应用，断线退避重连，
// 世代（epoch）变更时自动全量重同步。
package repl

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// Replica 是一个正在跟随主节点的复制客户端。
type Replica struct {
	masterURL string // 主节点控制 API 基地址，如 http://10.0.0.1:16380
	token     string // 主节点 CONTROL_TOKEN
	manager   *redis.TenantManager
	rdb       *persistence.RDB
	rdbPath   string

	client *http.Client
	cancel context.CancelFunc
	done   chan struct{}

	epoch  atomic.Int64
	offset atomic.Int64
	// lastErr 供状态接口暴露最近一次同步错误
	lastErr atomic.Value
	// linked 表示当前是否挂在主节点的流上（区分「连着但没数据」与「断了」）
	linked atomic.Bool
	// appliedAt 是最后一次成功应用条目的时刻（UnixNano），用于判断静默时长
	appliedAt atomic.Int64
	// bootstraps/applied 是累计计数，长期趋势比瞬时值更能说明问题
	bootstraps atomic.Int64
	applied    atomic.Int64
	startedAt  time.Time
}

// Status 是从节点复制状态快照，供控制 API 暴露。
type Status struct {
	MasterURL     string `json:"master_url"`
	Linked        bool   `json:"linked"`
	Epoch         int64  `json:"epoch"`
	Offset        int64  `json:"offset"`
	AppliedTotal  int64  `json:"applied_total"`
	Bootstraps    int64  `json:"bootstraps"`
	IdleSeconds   int64  `json:"idle_seconds"`
	UptimeSeconds int64  `json:"uptime_seconds"`
	LastError     string `json:"last_error,omitempty"`
}

// Snapshot 返回当前复制状态。
//
// idle_seconds 是运维判读的关键：linked=true 但 idle 持续增长，说明流还连着
// 却没有数据流动（主节点空闲，或某个环节卡住）；linked=false 才是真断链。
func (r *Replica) Snapshot() Status {
	st := Status{
		MasterURL:     r.masterURL,
		Linked:        r.linked.Load(),
		Epoch:         r.epoch.Load(),
		Offset:        r.offset.Load(),
		AppliedTotal:  r.applied.Load(),
		Bootstraps:    r.bootstraps.Load(),
		UptimeSeconds: int64(time.Since(r.startedAt).Seconds()),
	}
	if at := r.appliedAt.Load(); at > 0 {
		st.IdleSeconds = int64(time.Since(time.Unix(0, at)).Seconds())
	}
	if v, ok := r.lastErr.Load().(string); ok {
		st.LastError = v
	}
	return st
}

// Start 启动复制循环（异步）。
func Start(masterURL, token string, manager *redis.TenantManager, rdb *persistence.RDB, rdbPath string) *Replica {
	ctx, cancel := context.WithCancel(context.Background())
	r := &Replica{
		masterURL: masterURL,
		token:     token,
		manager:   manager,
		rdb:       rdb,
		rdbPath:   rdbPath,
		// 流连接是长连接，不设总超时；连接建立本身设限
		client:    &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 30 * time.Second}},
		cancel:    cancel,
		done:      make(chan struct{}),
		startedAt: time.Now(),
	}
	go r.run(ctx)
	return r
}

// Stop 停止复制循环并等待退出（promote 或停机时调用）。
func (r *Replica) Stop() {
	r.cancel()
	<-r.done
}

// Position 返回当前已应用到的 (epoch, offset)。
func (r *Replica) Position() (int64, int64) {
	return r.epoch.Load(), r.offset.Load()
}

// run 是复制主循环：先引导拿到基线，之后一直跟流。
//
// 关键区分：普通断流（网络抖动、主节点重启监听、超时）只需从已应用的位点
// 续传；只有主节点 rewrite 导致位点作废（409）才需要重新引导。
// 把两者混为一谈的代价不是多跑一次——每次引导都会让主节点 rewrite 一遍 AOF，
// 于是「抖一下 → 全量重来 → 主节点 rewrite → epoch 变了 → 再全量重来」，
// 数据量越大越难收敛。
func (r *Replica) run(ctx context.Context) {
	defer close(r.done)

	var epoch, offset int64
	var appliedAtBootstrap, lastApplied int64
	hasBaseline := false
	backoff := time.Second
	waitBackoff := func() bool {
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return false
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
		return true
	}

	for {
		if ctx.Err() != nil {
			return
		}

		if !hasBaseline {
			e, o, err := r.bootstrap(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.lastErr.Store(err.Error())
				logger.Warn("replica bootstrap failed, retrying", "error", err, "backoff", backoff)
				if !waitBackoff() {
					return
				}
				continue
			}
			epoch, offset, hasBaseline = e, o, true
			r.bootstraps.Add(1)
			appliedAtBootstrap = r.applied.Load()
			logger.Info("replica bootstrapped", "epoch", epoch, "offset", offset)
		}

		newOffset, _, err := r.follow(ctx, epoch, offset)
		offset = newOffset
		if ctx.Err() != nil {
			return
		}

		// 退避只按「真的应用到了数据」重置，而不是按「连上了」或「引导成功了」。
		// 后两者在故障时照样会成功，于是一条恒定失败的增量能让从节点以固定
		// 频率无限重引导；只认实际进展，这种情况才会真正退到 30 秒。
		if applied := r.applied.Load(); applied > lastApplied {
			lastApplied = applied
			backoff = time.Second
		}

		switch {
		case err == nil:
			// follow 只在 ctx 取消时无错返回，上面已处理
			continue
		case isStale(err):
			logger.Info("replication position invalidated, full resync",
				"epoch", epoch, "offset", offset)
			hasBaseline = false
			// 引导之后一条都没应用上就又要重同步，说明重同步治不好这个病
			// （比如某条增量恒定应用失败）。这时必须退避：每次引导都会让
			// 主节点 rewrite 一遍 AOF，不退避就是拿从节点打自己的主节点。
			if r.applied.Load() == appliedAtBootstrap {
				logger.Warn("resync made no progress, backing off",
					"backoff", backoff, "last_error", err)
				if !waitBackoff() {
					return
				}
			}
			continue
		default:
			r.lastErr.Store(err.Error())
			logger.Warn("replication stream interrupted, resuming from offset",
				"error", err, "epoch", epoch, "offset", offset, "backoff", backoff)
			if !waitBackoff() {
				return
			}
		}
	}
}

// bootstrap 请求主节点固化基线、下载快照并整体替换本地状态。
func (r *Replica) bootstrap(ctx context.Context) (int64, int64, error) {
	var pos struct {
		Epoch  int64 `json:"epoch"`
		Offset int64 `json:"offset"`
	}
	if err := r.call(ctx, http.MethodPost, "/api/v1/replication/bootstrap", &pos); err != nil {
		return 0, 0, err
	}

	// 下载快照到本地 RDB 路径
	req, err := r.request(ctx, http.MethodGet, "/api/v1/rdb/export")
	if err != nil {
		return 0, 0, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("rdb export: HTTP %d", resp.StatusCode)
	}
	tmp := r.rdbPath + ".resync"
	f, err := os.Create(tmp)
	if err != nil {
		return 0, 0, err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return 0, 0, err
	}
	if err := f.Close(); err != nil {
		return 0, 0, err
	}
	if err := os.Rename(tmp, r.rdbPath); err != nil {
		return 0, 0, err
	}

	// 全量替换：清空现有租户后按快照重建。
	// 从节点只读，且本循环是唯一写入方，清空-重建之间不会有并发写。
	for _, id := range r.manager.ListTenants() {
		_ = r.manager.DeleteTenant(id)
	}
	if err := r.rdb.Load(); err != nil {
		return 0, 0, fmt.Errorf("load snapshot: %w", err)
	}

	r.epoch.Store(pos.Epoch)
	r.offset.Store(pos.Offset)
	return pos.Epoch, pos.Offset, nil
}

type staleError struct{}

func (staleError) Error() string { return "stale replication position" }

func isStale(err error) bool {
	_, ok := err.(staleError)
	return ok
}

// follow 从 (epoch, offset) 起持续应用增量。
// 返回最后应用到的位点、本次是否真正挂上了流，以及断开原因。
func (r *Replica) follow(ctx context.Context, epoch, offset int64) (int64, bool, error) {
	req, err := r.request(ctx, http.MethodGet,
		fmt.Sprintf("/api/v1/replication/stream?epoch=%d&offset=%d", epoch, offset))
	if err != nil {
		return offset, false, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return offset, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return offset, false, staleError{}
	}
	if resp.StatusCode != http.StatusOK {
		return offset, false, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	r.linked.Store(true)
	r.lastErr.Store("")
	defer r.linked.Store(false)

	reader := bufio.NewReaderSize(resp.Body, 256*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			var entry persistence.AOFEntry
			if jerr := json.Unmarshal(line, &entry); jerr != nil {
				return offset, true, fmt.Errorf("bad entry at offset %d: %w", offset, jerr)
			}
			if aerr := persistence.ApplyEntry(r.manager, entry); aerr != nil {
				// 应用失败说明主从状态已不一致，全量重同步兜底
				logger.Error("apply replication entry failed, forcing resync",
					"error", aerr, "command", entry.Command)
				return offset, true, staleError{}
			}
			offset += int64(len(line))
			r.offset.Store(offset)
			r.applied.Add(1)
			r.appliedAt.Store(time.Now().UnixNano())
		}
		if err != nil {
			// 含 io.EOF：主节点断流。位点已经推进到 offset，外层从这里续传，
			// 不需要重新引导。
			return offset, true, err
		}
	}
}

func (r *Replica) request(ctx context.Context, method, path string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.masterURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	return req, nil
}

func (r *Replica) call(ctx context.Context, method, path string, out any) error {
	req, err := r.request(ctx, method, path)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, body)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
