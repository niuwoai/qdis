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
		client: &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 30 * time.Second}},
		cancel: cancel,
		done:   make(chan struct{}),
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

func (r *Replica) run(ctx context.Context) {
	defer close(r.done)
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := r.syncOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.lastErr.Store(err.Error())
			logger.Warn("replication interrupted, retrying", "error", err, "backoff", backoff)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// syncOnce 执行一轮「引导 + 跟流」。返回错误表示需要退避重试。
func (r *Replica) syncOnce(ctx context.Context) error {
	epoch, offset, err := r.bootstrap(ctx)
	if err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}
	logger.Info("replica bootstrapped", "epoch", epoch, "offset", offset)

	for {
		newOffset, err := r.follow(ctx, epoch, offset)
		offset = newOffset
		if err != nil {
			if isStale(err) {
				// 主节点发生了 rewrite：位点作废，回到引导
				logger.Info("replication epoch changed on master, full resync")
				return nil
			}
			return fmt.Errorf("stream: %w", err)
		}
		if ctx.Err() != nil {
			return nil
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

// follow 从 (epoch, offset) 起持续应用增量，返回最后应用到的位点。
func (r *Replica) follow(ctx context.Context, epoch, offset int64) (int64, error) {
	req, err := r.request(ctx, http.MethodGet,
		fmt.Sprintf("/api/v1/replication/stream?epoch=%d&offset=%d", epoch, offset))
	if err != nil {
		return offset, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return offset, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return offset, staleError{}
	}
	if resp.StatusCode != http.StatusOK {
		return offset, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	reader := bufio.NewReaderSize(resp.Body, 256*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			var entry persistence.AOFEntry
			if jerr := json.Unmarshal(line, &entry); jerr != nil {
				return offset, fmt.Errorf("bad entry at offset %d: %w", offset, jerr)
			}
			if aerr := persistence.ApplyEntry(r.manager, entry); aerr != nil {
				// 应用失败说明主从状态已不一致，全量重同步兜底
				logger.Error("apply replication entry failed, forcing resync",
					"error", aerr, "command", entry.Command)
				return offset, staleError{}
			}
			offset += int64(len(line))
			r.offset.Store(offset)
		}
		if err != nil {
			return offset, err // 含 io.EOF：主节点断流，外层重连续传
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
