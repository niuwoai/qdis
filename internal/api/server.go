package api

import (
	"net/http"
	"strings"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// Server REST API 服务器
type Server struct {
	addr            string
	token           string
	manager         *redis.TenantManager
	redisPort       string
	persistencePath string
	version         string
	server          *http.Server
	aof             *persistence.AOF
	rdb             *persistence.RDB
	promote         func() error // 从节点转主回调，仅从节点模式注入
	replicaStatus   func() any   // 从节点复制状态快照，仅从节点模式注入
}

// NewServer 创建 REST API 服务器
func NewServer(addr, token string, manager *redis.TenantManager, redisPort string, persistencePath string) *Server {
	return &Server{
		addr:            addr,
		token:           token,
		manager:         manager,
		redisPort:       redisPort,
		persistencePath: persistencePath,
		version:         config.Version,
	}
}

// SetAOF 设置 AOF 追加日志。
func (s *Server) SetAOF(aof *persistence.AOF) {
	s.aof = aof
}

// SetPromote 注入从节点转主的回调（仅从节点模式设置）。
func (s *Server) SetPromote(fn func() error) {
	s.promote = fn
}

// SetReplicaStatus 注入从节点复制状态查询（仅从节点模式设置）。
func (s *Server) SetReplicaStatus(fn func() any) {
	s.replicaStatus = fn
}

// SetRDB 设置 RDB 管理器，用于触发 AOF rewrite 时写入基线快照。
func (s *Server) SetRDB(rdb *persistence.RDB) {
	s.rdb = rdb
}

// 请求体最大 1MB
const maxRequestBodyBytes = 1024 * 1024

// longRunningEndpoints 是耗时随数据量增长、不该受 WriteTimeout 约束的接口。
// 其余接口保留超时——它们的耗时应该是恒定的，超时了就是真出了问题。
var longRunningEndpoints = map[string]bool{
	"/api/v1/rdb/export":            true,
	"/api/v1/aof/rewrite":           true,
	"/api/v1/replication/bootstrap": true,
	"/api/v1/replication/stream":    true,
}

// clearWriteDeadline 摘掉本次响应的写超时。
// 依赖 responseWriter 实现 Unwrap()，否则 ResponseController 找不到底层连接。
func clearWriteDeadline(w http.ResponseWriter) error {
	return http.NewResponseController(w).SetWriteDeadline(time.Time{})
}

// Start 启动服务器
func (s *Server) Start() error {
	handlers := NewHandlers(s.manager, s.redisPort, s.persistencePath)
	handlers.SetAOF(s.aof)
	handlers.SetRDB(s.rdb)
	mux := http.NewServeMux()

	// 健康检查不需要认证（仍需限速）
	mux.HandleFunc("/api/v1/health", handlers.Health)

	// 其他接口需要认证
	apiHandler := AuthMiddleware(s.token)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// POST/PATCH/PUT 限制请求体大小
		if r.Method == http.MethodPost || r.Method == http.MethodPatch || r.Method == http.MethodPut {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		}
		path := r.URL.Path

		// 快照导出、rewrite、引导、复制流的耗时由数据量决定，不由代码决定。
		// 让它们受 WriteTimeout 约束等于给「数据集多大算正常」定了个隐藏上限，
		// 超过就静默失败，所以这几条整体豁免。
		if longRunningEndpoints[path] {
			_ = clearWriteDeadline(w)
		}

		if path == "/api/v1/status" && r.Method == http.MethodGet {
			handlers.Status(w, r)
			return
		}
		if path == "/api/v1/rdb/export" && r.Method == http.MethodGet {
			handlers.ExportRDB(w, r)
			return
		}
		if path == "/api/v1/aof/rewrite" && r.Method == http.MethodPost {
			handlers.RewriteAOF(w, r)
			return
		}
		if path == "/api/v1/aof/config" {
			handlers.AOFConfig(w, r)
			return
		}
		if path == "/api/v1/replication/bootstrap" && r.Method == http.MethodPost {
			s.handleReplicationBootstrap(w, r)
			return
		}
		if path == "/api/v1/replication/stream" && r.Method == http.MethodGet {
			s.handleReplicationStream(w, r)
			return
		}
		if path == "/api/v1/replication/status" && r.Method == http.MethodGet {
			s.handleReplicationStatus(w, r)
			return
		}
		if path == "/api/v1/replication/promote" && r.Method == http.MethodPost {
			s.handleReplicationPromote(w, r)
			return
		}
		if strings.HasPrefix(path, "/api/v1/tenants/") {
			if strings.HasSuffix(path, "/stats") {
				handlers.GetTenantStats(w, r)
			} else if r.Method == http.MethodGet {
				handlers.GetTenant(w, r)
			} else if r.Method == http.MethodPatch {
				handlers.UpdateTenant(w, r)
			} else if r.Method == http.MethodDelete {
				handlers.DeleteTenant(w, r)
			} else {
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		} else if path == "/api/v1/tenants" && r.Method == http.MethodPost {
			handlers.CreateTenant(w, r)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	mux.Handle("/api/v1/", apiHandler)

	// 版本号 + 限速 + 请求日志（便于收集与审计）
	versionHeader := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-QLite-Version", s.version)
			h.ServeHTTP(w, r)
		})
	}
	s.server = &http.Server{
		Addr:         s.addr,
		Handler:      versionHeader(LoggingMiddleware(RateLimitMiddleware(mux))),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	logger.Info("Control API server listening", "addr", s.addr)
	return s.server.ListenAndServe()
}

// Stop 停止服务器
func (s *Server) Stop() error {
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}
