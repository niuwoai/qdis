package api

import (
	"context"
	"crypto/rand"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

// Server REST API 服务器
type Server struct {
	addr            string
	token           string
	manager         *redis.TenantManager
	redisPort       string
	persistencePath string
	statusAOFPath   string
	version         string
	server          *http.Server
	mountExtra      func(*http.ServeMux)
	cancel          context.CancelFunc
	aof             atomic.Pointer[persistence.AOF]
	rdb             *persistence.RDB
	sourceID        string
	handlersMu      sync.RWMutex
	bootstrapMu     sync.Mutex
	promoteMu       sync.Mutex
	stopping        atomic.Bool
	promote         func() error
	replicaStatus   func() repl.Status
}

// NewServer 创建 REST API 服务器
func NewServer(addr, token string, manager *redis.TenantManager, redisPort string, persistencePath string) *Server {
	s := &Server{
		sourceID:        rand.Text(),
		addr:            addr,
		token:           token,
		manager:         manager,
		redisPort:       redisPort,
		persistencePath: persistencePath,
		version:         config.Version,
	}
	s.server = s.httpServer()
	return s
}

// SetDiagnostics 在启动前注入可选路由。原管理接口不接受诊断凭据。
func (s *Server) SetDiagnostics(mount func(*http.ServeMux)) {
	s.mountExtra = mount
	if s.cancel != nil {
		s.cancel()
	}
	s.server = s.httpServer()
}

// SetStatusAOFPath 在 Serve 前设置仅供状态采集使用的路径，未打开日志时仍可检查容量。
func (s *Server) SetStatusAOFPath(path string) { s.statusAOFPath = path }

// SetAOF 在首次启动或升主成功时发布日志。解除只读必须晚于发布。
func (s *Server) SetAOF(aof *persistence.AOF) {
	s.aof.Store(aof)
}

// AOF 返回当前已发布的日志，供关停和角色查询使用。
func (s *Server) AOF() *persistence.AOF {
	return s.aof.Load()
}

// SetPromote 注入从节点转主的回调（仅从节点模式设置）。
func (s *Server) SetPromote(fn func() error) {
	s.promote = fn
}

// SetReplicaStatus 注入从节点复制状态查询（仅从节点模式设置）。
func (s *Server) SetReplicaStatus(fn func() repl.Status) {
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
	"/api/v1/replication/promote":   true,
}

// clearWriteDeadline 摘掉本次响应的写超时。
// 依赖 responseWriter 实现 Unwrap()，否则 ResponseController 找不到底层连接。
func clearWriteDeadline(w http.ResponseWriter) error {
	return http.NewResponseController(w).SetWriteDeadline(time.Time{})
}

// 只有经过完整引导并追平的在线从库才能接流量。存活检查独立于存储和上游状态。
func (s *Server) ready() bool {
	if s.stopping.Load() || s.manager.StorageError() != nil {
		return false
	}
	if redis.ReplicaMode.Load() {
		if s.replicaStatus == nil {
			return false
		}
		st := s.replicaStatus()
		return st.Linked && st.Synchronized
	}
	aof := s.AOF()
	return aof == nil || aof.HealthError() == nil
}

func (s *Server) httpServer() *http.Server {
	mux := http.NewServeMux()
	probes := NewHandlers(s.manager, s.redisPort, s.persistencePath)
	mux.HandleFunc("/api/v1/live", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/api/v1/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && !s.ready() {
			writeJSONError(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		probes.Health(w, r)
	})

	// 其他接口需要认证
	apiHandler := AuthMiddleware(s.token)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// POST/PATCH/PUT 限制请求体大小
		if r.Method == http.MethodPost || r.Method == http.MethodPatch || r.Method == http.MethodPut {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		}
		path := r.URL.Path
		// 先读角色再取日志指针。否则跨越升主的请求可能拿旧的 nil 日志执行写入。
		if redis.ReplicaMode.Load() && r.Method != http.MethodGet &&
			(path == "/api/v1/tenants" || strings.HasPrefix(path, "/api/v1/tenants/")) {
			writeJSONError(w, http.StatusForbidden, "READONLY replica cannot modify tenants")
			return
		}
		handlers := NewHandlers(s.manager, s.redisPort, s.persistencePath)
		handlers.SetAOF(s.AOF())
		handlers.SetRDB(s.rdb)

		// 快照导出、rewrite、引导、复制流的耗时由数据量决定，不由代码决定。
		// 让它们受 WriteTimeout 约束等于给「数据集多大算正常」定了个隐藏上限，
		// 超过就静默失败，所以这几条整体豁免。
		if longRunningEndpoints[path] {
			_ = clearWriteDeadline(w)
		}

		if path == "/api/v1/status" && r.Method == http.MethodGet {
			handlers.statusAOFPath = s.statusAOFPath
			handlers.Status(w, r)
			return
		}
		if path == "/api/v1/rdb/export" && r.Method == http.MethodGet {
			if r.URL.Query().Has("epoch") || r.Header.Get(repl.SourceHeader) != "" {
				s.handleReplicationExport(w, r)
				return
			}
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

	// 业务限流不能使存活探针返回 429 而触发无谓的容器重启。
	mux.Handle("/api/v1/", RateLimitMiddleware(apiHandler))

	// 版本号 + 限速 + 请求日志（便于收集与审计）
	versionHeader := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.handlersMu.RLock()
			defer s.handlersMu.RUnlock()
			w.Header().Set("X-QLite-Version", s.version)
			if s.stopping.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		})
	}
	var handler http.Handler = LoggingMiddleware(mux)
	if s.mountExtra != nil {
		// 浏览器、MCP 和节点采集不走原控制凭据、限流器或含客户端地址的访问日志。
		root := http.NewServeMux()
		root.Handle("/", handler)
		s.mountExtra(root)
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// 新路由仅接受 TLS 或同机反代。无需相信客户端传入的转发头。
			if r.TLS == nil {
				peer, _, err := net.SplitHostPort(r.RemoteAddr)
				if err != nil || !net.ParseIP(peer).IsLoopback() {
					if _, pattern := root.Handler(r); pattern != "/" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
				}
			}
			root.ServeHTTP(w, r)
		})
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	return &http.Server{
		BaseContext:  func(net.Listener) context.Context { return baseCtx },
		Addr:         s.addr,
		Handler:      versionHeader(handler),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
}

// Start 独立启动控制服务。
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve 由主进程在两个端口都绑定成功后调用。
func (s *Server) Serve(ln net.Listener) error {
	logger.Info("Control API server listening", "addr", ln.Addr().String())
	return s.server.Serve(ln)
}

// Stop 先断开长连接，再等待已有请求（特别是升主）完成，之后才可关闭存储。
func (s *Server) Stop() error {
	s.stopping.Store(true)
	s.cancel()
	err := s.server.Close()
	s.handlersMu.Lock()
	s.handlersMu.Unlock()
	return err
}
