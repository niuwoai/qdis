// Package console 隔离浏览器会话、MCP 客户端授权和原有控制 API。
package console

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
)

const (
	loginTTL       = 5 * time.Minute
	sessionTTL     = 15 * time.Minute
	consentTTL     = 5 * time.Minute
	codeTTL        = time.Minute
	grantTTL       = 10 * time.Minute
	maxEntries     = 1024
	maxBody        = 32 << 10
	maxResult      = 256 << 10
	maxConcurrent  = 16
	maxCallsPerMin = 60
	streamDeadline = 30 * time.Second
	scope          = "diagnostics:read"
	callbackPath   = "/admin/callback"
	consolePath    = "/admin/"
	resourcePath   = "/mcp"
	loginCookie    = "__Host-qdis-login"
	sessionCookie  = "__Host-qdis-session"
	protectedPath  = "/.well-known/oauth-protected-resource/mcp"
	metadataPath   = "/.well-known/oauth-authorization-server"
)

// Principal 只接收已验证的、去标识化的主体，不持有上游令牌。
type Principal struct {
	ID      string
	Groups  []string
	Expires time.Time
}

type Identity interface {
	LoginURL(state, nonce, verifier string) string
	Exchange(ctx context.Context, code, nonce, verifier string) (Principal, error)
}

// ReadFunc 只能返回服务端生成的脱敏视图。tool 为空表示 Web 的完整共享预览。
type ReadFunc func(ctx context.Context, cluster, tool string) (json.RawMessage, error)

type Client struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Redirect string `json:"redirect_uri"`
}

type Config struct {
	Origin  string              `json:"origin"`
	Groups  map[string][]string `json:"groups"` // 集群别名 -> 允许的组
	Clients []Client            `json:"clients"`
}

// 各类临时对象均有上限，按访问惰性过期；重启后授权全部失效。
type Server struct {
	origin   string
	host     string
	clients  map[string]Client
	groups   map[string][]string
	identity Identity
	read     ReadFunc
	mux      *http.ServeMux
	mcp      http.Handler
	slots    chan struct{}
	controls chan struct{}
	now      func() time.Time

	mu       sync.Mutex
	logins   map[string]login
	sessions map[string]*session
	pending  map[string]request
	codes    map[string]code
	grants   map[string]*grant
	enabled  map[string]bool

	// 只需覆盖登录窗口，防止交换中的旧断言在停用通知之后建立新会话。
	revokedAt map[string]time.Time
	closed    bool
}

var alias = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func validRedirect(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.ContainsAny(raw, "#\\") {
		return false
	}
	if strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return false
		}
	}
	return u.Scheme == "https" || (u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
}

// New 不启动监听。未配置任何一个组件时拒绝构造，不提供测试登录或控制令牌回退。
func New(cfg Config, id Identity, read ReadFunc, page http.Handler) (*Server, error) {
	u, err := url.Parse(cfg.Origin)
	if err != nil || !validRedirect(cfg.Origin) || u.Scheme != "https" || u.Path != "" || cfg.Origin != "https://"+u.Host {
		return nil, errors.New("console: origin must be an HTTPS origin without a path")
	}
	if id == nil || read == nil || page == nil || len(cfg.Groups) == 0 || len(cfg.Clients) == 0 {
		return nil, errors.New("console: missing identity, source, page, groups or registered clients")
	}
	s := &Server{
		origin: cfg.Origin, host: u.Host, clients: make(map[string]Client), groups: make(map[string][]string),
		identity: id, read: read, mux: http.NewServeMux(), now: time.Now,
		slots: make(chan struct{}, maxConcurrent), controls: make(chan struct{}, maxConcurrent),
		logins: make(map[string]login), sessions: make(map[string]*session), pending: make(map[string]request),
		revokedAt: make(map[string]time.Time),
		codes:     make(map[string]code), grants: make(map[string]*grant), enabled: make(map[string]bool),
	}
	for cluster, groups := range cfg.Groups {
		if !alias.MatchString(cluster) || net.ParseIP(cluster) != nil || len(groups) == 0 || slices.ContainsFunc(groups, func(g string) bool { return strings.TrimSpace(g) == "" }) {
			return nil, errors.New("console: invalid cluster alias or group mapping")
		}
		s.groups[cluster] = slices.Clone(groups)
	}
	for _, c := range cfg.Clients {
		if !alias.MatchString(c.ID) || strings.TrimSpace(c.Name) == "" || len(c.Name) > 96 || !validRedirect(c.Redirect) || s.clients[c.ID].ID != "" {
			return nil, errors.New("console: invalid registration or duplicate client ID")
		}
		s.clients[c.ID] = c
	}
	s.mcp = s.transport()
	s.mux.HandleFunc("GET /admin/login", s.login)
	s.mux.HandleFunc("GET "+callbackPath, s.callback)
	s.mux.HandleFunc("/admin/api/", s.admin)
	s.mux.Handle("GET /admin/{$}", page)
	s.mux.Handle("GET /admin/app.js", page)
	s.mux.Handle("GET /admin/app.css", page)
	s.mux.HandleFunc("GET "+protectedPath, s.metadata)
	s.mux.HandleFunc("GET "+metadataPath, s.metadata)
	s.mux.HandleFunc("GET /oauth/authorize", s.authorize)
	s.mux.HandleFunc("POST /oauth/token", s.token)
	s.mux.HandleFunc(resourcePath, s.call)
	return s, nil
}

// Mount 只挂载明确的管理路径。调用方保留原有管理 API 的独立认证与请求预算。
func (s *Server) Mount(mux *http.ServeMux) {
	for _, path := range []string{consolePath, protectedPath, metadataPath, "/oauth/authorize", "/oauth/token", resourcePath} {
		mux.Handle(path, s)
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("X-QLite-Version", config.Version)
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'self'")
	origins := r.Header.Values("Origin")
	if !strings.EqualFold(r.Host, s.host) || len(origins) > 1 || (len(origins) == 1 && origins[0] != s.origin) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if len(r.URL.RawQuery) > maxBody {
		w.WriteHeader(http.StatusRequestURITooLong)
		return
	}
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	}
	// 采集占满并发配额时，管理员仍能撤销、关闭访问和退出。
	slots := s.controls
	if r.URL.Path == resourcePath || r.URL.Path == "/admin/api/preview" {
		slots = s.slots
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	s.mux.ServeHTTP(w, r)
}

func randomID() string {
	var b [32]byte
	rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func digest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		logger.Warn("console response failed", "status", status)
	}
}

func contentType(r *http.Request, want string) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && media == want
}

func decode(r *http.Request, v any) bool {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	return d.Decode(v) == nil && errors.Is(d.Decode(new(json.RawMessage)), io.EOF)
}

func (s *Server) snapshot(ctx context.Context, cluster, tool string) (json.RawMessage, error) {
	b, err := s.read(ctx, cluster, tool)
	if err != nil || len(b) == 0 || len(b) > maxResult || !json.Valid(b) || b[0] != '{' {
		return nil, fmt.Errorf("diagnostic view unavailable: %s", tool)
	}
	return b, ctx.Err()
}
