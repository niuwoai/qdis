// Package adminplane connects the optional console and read-only node service.
package adminplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"golang.org/x/time/rate"

	"qlite-redis/config"
	"qlite-redis/internal/console"
	"qlite-redis/internal/diagnostics"
	"qlite-redis/internal/identity"
	"qlite-redis/web"
)

const (
	minKeyBytes = 32
	maxClusters = 64
)

var (
	keyName          = regexp.MustCompile(`^QDIS_NODE_KEY_[A-Z0-9_]{1,64}$`)
	errMissingBundle = errors.New("diagnostic console requires a binary built with -tags qdis_web")
)

type settings struct {
	Origin string `json:"origin"`
	OIDC   struct {
		Issuer     string   `json:"issuer"`
		ClientID   string   `json:"client_id"`
		GroupClaim string   `json:"group_claim"`
		Scopes     []string `json:"scopes"`
	} `json:"oidc"`
	Clients  []console.Client `json:"clients"`
	Clusters []struct {
		ID     string   `json:"id"`
		Groups []string `json:"groups"`
		Nodes  []struct {
			Alias    string `json:"alias"`
			URL      string `json:"url"`
			Role     string `json:"role"`
			Upstream string `json:"upstream"`
			KeyEnv   string `json:"key_env"`
		} `json:"nodes"`
	} `json:"clusters"`
}

// Plane 同一进程可以仅提供节点采集、仅提供控制台，或两者兼有。
type Plane struct {
	console *console.Server
	node    http.Handler
}

func (p *Plane) Mount(mux *http.ServeMux) {
	if p.node != nil {
		mux.Handle(diagnostics.SamplePath, p.node)
	}
	if p.console != nil {
		p.console.Mount(mux)
	}
}

func (p *Plane) Close() {
	if p.console != nil {
		p.console.Close()
	}
}

func validKey(k string, cfg *config.Config) bool {
	return len(k) >= minKeyBytes && len(k) <= 512 && k != cfg.ControlToken && k != cfg.MasterToken && k != cfg.OIDCClientSecret && diagnostics.ValidKeyFormat(k)
}

func parse(raw string, cfg *config.Config) (console.Config, identity.Config, map[string][]diagnostics.Member, error) {
	var spec settings
	var access console.Config
	var id identity.Config
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&spec) != nil || !errors.Is(d.Decode(new(json.RawMessage)), io.EOF) || len(spec.Clusters) == 0 || len(spec.Clusters) > maxClusters {
		return access, id, nil, errors.New("invalid QDIS_DIAGNOSTICS structure or cluster count")
	}
	access = console.Config{Origin: spec.Origin, Clients: spec.Clients, Groups: make(map[string][]string)}
	id = identity.Config{
		Issuer: spec.OIDC.Issuer, ClientID: spec.OIDC.ClientID, ClientSecret: cfg.OIDCClientSecret,
		RedirectURL: spec.Origin + "/admin/callback", GroupClaim: spec.OIDC.GroupClaim, Scopes: spec.OIDC.Scopes,
	}
	if id.GroupClaim == "" {
		id.GroupClaim = "groups"
	}
	members := make(map[string][]diagnostics.Member)
	localAssigned := false
	origins := make(map[string]bool)
	keys := make(map[string]bool)
	for i, cluster := range spec.Clusters {
		if _, duplicate := access.Groups[cluster.ID]; duplicate || !diagnostics.ValidAlias(cluster.ID) {
			return access, id, nil, fmt.Errorf("cluster %d: duplicate or invalid alias", i)
		}
		access.Groups[cluster.ID] = cluster.Groups
		members[cluster.ID] = make([]diagnostics.Member, 0, len(cluster.Nodes))
		for j, n := range cluster.Nodes {
			m := diagnostics.Member{Alias: n.Alias, Role: n.Role, Upstream: n.Upstream, URL: n.URL}
			if n.URL == "" {
				// 同一本机只属于一个权限域，防止误将本地数据暴露给其他集群管理员。
				if localAssigned || n.KeyEnv != "" {
					return access, id, nil, fmt.Errorf("cluster %d node %d: invalid local member", i, j)
				}
				localAssigned = true
			} else {
				origin := strings.TrimSuffix(strings.ToLower(n.URL), ":443")
				if origins[origin] {
					return access, id, nil, fmt.Errorf("cluster %d node %d: duplicate node origin", i, j)
				}
				origins[origin] = true
				if !keyName.MatchString(n.KeyEnv) {
					return access, id, nil, fmt.Errorf("cluster %d node %d: invalid key reference", i, j)
				}
				m.Key = os.Getenv(n.KeyEnv)
				if !validKey(m.Key, cfg) || m.Key == cfg.DiagnosticNodeKey || keys[m.Key] {
					return access, id, nil, fmt.Errorf("cluster %d node %d: missing, reused or unsafe collection key", i, j)
				}
				keys[m.Key] = true
			}
			members[cluster.ID] = append(members[cluster.ID], m)
		}
		if err := diagnostics.Validate(members[cluster.ID]); err != nil {
			return access, id, nil, fmt.Errorf("cluster %d: invalid member list", i)
		}
	}
	return access, id, members, nil
}

type provider struct{ *identity.Provider }

func (p provider) Exchange(ctx context.Context, code, nonce, verifier string) (console.Principal, error) {
	person, err := p.Provider.Exchange(ctx, code, nonce, verifier)
	if err != nil {
		return console.Principal{}, fmt.Errorf("verify administrator: %w", err)
	}
	return console.Principal{ID: person.ID, Groups: person.Groups, Expires: person.Expires}, nil
}

func New(ctx context.Context, cfg *config.Config, local Local) (*Plane, error) {
	return newPlane(ctx, cfg, local, web.Handler())
}

func newPlane(ctx context.Context, cfg *config.Config, local Local, page http.Handler) (*Plane, error) {
	if cfg.DiagnosticsJSON == "" && cfg.DiagnosticNodeKey == "" {
		return nil, nil
	}
	p := &Plane{}
	if cfg.DiagnosticUpstream != "" && !diagnostics.ValidAlias(cfg.DiagnosticUpstream) {
		return nil, errors.New("invalid diagnostic upstream alias")
	}
	local.Upstream, local.AOFPath = cfg.DiagnosticUpstream, cfg.AOFPath
	if cfg.DiagnosticNodeKey != "" {
		if !validKey(cfg.DiagnosticNodeKey, cfg) {
			return nil, errors.New("node sampling requires an independent key of at least 32 bytes")
		}
		handler := diagnostics.Handler(cfg.DiagnosticNodeKey, local.sample)
		// 独立预算，不消耗存活探针、复制和旧管理 API 的请求配额。
		limiter := rate.NewLimiter(4, 8)
		p.node = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if !limiter.Allow() {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			handler.ServeHTTP(w, r.WithContext(ctx))
		})
	}
	if cfg.DiagnosticsJSON == "" {
		return p, nil
	}
	if cfg.OIDCClientSecret != "" && (cfg.OIDCClientSecret == cfg.ControlToken || cfg.OIDCClientSecret == cfg.MasterToken) {
		return nil, errors.New("OIDC credentials must be independent")
	}
	access, options, members, err := parse(cfg.DiagnosticsJSON, cfg)
	if err != nil {
		return nil, err
	}
	if page == nil {
		return nil, errMissingBundle
	}
	id, err := identity.New(ctx, options)
	if err != nil {
		return nil, errors.New("OIDC discovery or client configuration failed")
	}
	collector := diagnostics.New(nil, local.sample)
	read := func(ctx context.Context, cluster, tool string) (json.RawMessage, error) {
		nodes, ok := members[cluster]
		if !ok {
			return nil, errors.New("unknown cluster")
		}
		report, err := collector.Collect(ctx, cluster, nodes)
		if err != nil {
			return nil, fmt.Errorf("collect cluster sample: %w", err)
		}
		if tool == "" {
			return json.Marshal(report)
		}
		return json.Marshal(report.View(tool))
	}
	p.console, err = console.New(access, provider{id}, read, page)
	if err != nil {
		return nil, fmt.Errorf("configure administrator console: %w", err)
	}
	return p, nil
}
