package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
)

const (
	Overview    = "cluster_overview"
	Replication = "replication_status"
	Persistence = "persistence_status"
	Resources   = "resource_pressure"
)

// 零参数工具。授权时已绑定唯一集群，不能用工具参数指定额外资源。
var tools = []struct{ name, description string }{
	{Overview, "Expected nodes, coverage, roles and readiness. Missing samples are unknown, not healthy or down."},
	{Replication, "Replication link and positions. Compare byte offsets only for fresh samples on the same upstream and epoch. Idle time is not lag."},
	{Persistence, "Persistence configuration, AOF writes, rewrite and snapshot evidence. File presence does not prove recoverability."},
	{Resources, "Point-in-time memory, storage, load and aggregate tenant pressure. Missing metrics are not zero."},
}

type callKey struct{}

type authorizedCall struct {
	grant *grant
	ctx   context.Context
}

func (s *Server) transport() http.Handler {
	// SDK 原始请求错误可能包含任意工具参数，审计由外围的字段白名单负责。
	quiet := slog.New(slog.DiscardHandler)
	server := mcp.NewServer(&mcp.Implementation{Name: "qdis-diagnostics", Version: config.Version}, &mcp.ServerOptions{Logger: quiet})
	closed := false
	for _, t := range tools {
		mcp.AddTool(server, &mcp.Tool{
			Name: t.name, Description: t.description,
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &closed},
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false},
		}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
			call, ok := ctx.Value(callKey{}).(authorizedCall)
			if !ok {
				return nil, nil, errors.New("authorization required")
			}
			s.mu.Lock()
			call.grant.used = s.now()
			s.mu.Unlock()
			started := time.Now()
			data, err := s.snapshot(call.ctx, call.grant.cluster, t.name)
			result := "ok"
			if err != nil || call.grant.ctx.Err() != nil || call.ctx.Err() != nil {
				result = "unavailable"
			}
			logger.Info("mcp_tool", "actor", call.grant.owner[:12], "client", call.grant.client.ID, "cluster", call.grant.cluster,
				"tool", t.name, "result", result, "duration_ms", time.Since(started).Milliseconds())
			if result != "ok" {
				return nil, nil, errors.New("diagnostics unavailable")
			}
			return nil, json.RawMessage(data), nil
		})
	}
	// 反代保留外部 Host，外层已精确校验固定 HTTPS origin 的 Host 及 Origin。
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		Stateless: true, MaxRequestBodyBytes: maxBody, Logger: quiet,
		DisableLocalhostProtection: true, PropagateRequestCancellation: true,
	})
}

func (s *Server) authenticate(r *http.Request) (*grant, int) {
	fields := strings.Fields(r.Header.Get("Authorization"))
	if len(r.Header.Values("Authorization")) != 1 || len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") || !challengePattern.MatchString(fields[1]) {
		return nil, http.StatusUnauthorized
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.grants[digest(fields[1])]
	now := s.now()
	if g == nil || !now.Before(g.expires) || !s.enabled[g.cluster] || s.sessions[g.session] == nil || g.ctx.Err() != nil {
		return nil, http.StatusUnauthorized
	}
	if now.Sub(g.window) >= time.Minute {
		g.window, g.calls = now, 0
	}
	if g.calls >= maxCallsPerMin {
		return nil, http.StatusTooManyRequests
	}
	g.calls++
	return g, http.StatusOK
}

func (s *Server) call(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	g, status := s.authenticate(r)
	if status != http.StatusOK {
		if status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata="%s%s", scope="%s"`, s.origin, protectedPath, scope))
		}
		logger.Warn("mcp_access", "status", status)
		w.WriteHeader(status)
		return
	}
	deadline := minTime(g.expires, time.Now().Add(streamDeadline))
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	// 只放宽这一个已授权的响应，不更改共用 HTTP 服务器或普通管理端点。
	if err := http.NewResponseController(w).SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	r = r.Clone(context.WithValue(ctx, callKey{}, authorizedCall{grant: g, ctx: ctx}))
	r.Header.Del("Authorization")
	r.Header.Del("Cookie")
	s.mcp.ServeHTTP(&guardedWriter{ResponseWriter: w, grant: g, ctx: ctx}, r)
}

// 即使客户端使用旧协议、SDK 未把 HTTP 取消信号传入工具，也不再写出被撤销的结果。
type guardedWriter struct {
	http.ResponseWriter
	grant     *grant
	ctx       context.Context
	committed bool
}

// SDK 在创建事件流时会重设 Cache-Control。首次显式写头、写入或刷新前
// 恢复禁止存储的约束，同时保留事件流的 no-transform。
func (w *guardedWriter) protectHeaders() {
	if w.committed {
		return
	}
	w.committed = true
	if w.Header().Get("Content-Type") == "text/event-stream" {
		w.Header().Set("Cache-Control", "no-store, no-transform")
	} else {
		w.Header().Set("Cache-Control", "no-store")
	}
}

func (w *guardedWriter) WriteHeader(status int) {
	w.protectHeaders()
	w.ResponseWriter.WriteHeader(status)
}

func (w *guardedWriter) Write(data []byte) (int, error) {
	if w.ctx.Err() != nil || w.grant.ctx.Err() != nil {
		return 0, context.Canceled
	}
	w.protectHeaders()
	return w.ResponseWriter.Write(data)
}

func (w *guardedWriter) Flush() {
	w.protectHeaders()
	if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
		logger.Warn("mcp_stream", "result", "flush_failed")
	}
}

func (w *guardedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
