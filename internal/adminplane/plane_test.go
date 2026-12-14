package adminplane

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"

	"qlite-redis/config"
	"qlite-redis/internal/identity/oidctest"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/web"
)

func localFixture(t *testing.T) Local {
	t.Helper()
	dir := t.TempDir()
	m := redis.NewTenantManagerForPersistence(dir)
	t.Cleanup(m.Close)
	return Local{Manager: m, Log: func() *persistence.AOF { return nil }, DumpPath: filepath.Join(dir, "snapshot.rdb")}
}

func TestOffAndBadConfiguration(t *testing.T) {
	local := localFixture(t)
	if p, err := New(t.Context(), &config.Config{}, local); err != nil || p != nil {
		t.Fatal("control plane must be disabled by default")
	}
	control := rand.Text() + rand.Text()
	cases := []config.Config{
		{DiagnosticNodeKey: control, ControlToken: control},
		{DiagnosticNodeKey: control, MasterToken: control},
		{DiagnosticNodeKey: rand.Text()},
		{DiagnosticNodeKey: control + ":"},
		{DiagnosticNodeKey: control, DiagnosticUpstream: "127.0.0.1"},
		{DiagnosticsJSON: "{}"},
		{DiagnosticsJSON: `{"clusters":[{"id":"alpha","nodes":[{"key_env":"CONTROL_TOKEN","url":"https://node.invalid"}]}]}`},
		{DiagnosticsJSON: `{"clusters":[{"id":"alpha","nodes":[{"alias":"m","role":"master"}]},{"id":"alpha"}]}`},
	}
	for i := range cases {
		if _, err := New(t.Context(), &cases[i], local); err == nil || strings.Contains(err.Error(), control) {
			t.Fatalf("case %d did not fail safely", i)
		}
	}
}

func TestRemoteNodeIsolation(t *testing.T) {
	const inventory = `{"clusters":[
		{"id":"alpha","nodes":[{"alias":"a","role":"master","url":"https://a.example.invalid","key_env":"QDIS_NODE_KEY_A"}]},
		{"id":"beta","nodes":[{"alias":"b","role":"master","url":"https://b.example.invalid","key_env":"QDIS_NODE_KEY_B"}]}
	]}`
	a, b := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	for _, tc := range []struct {
		name, raw, second, inbound string
		valid                      bool
	}{
		{"distinct", inventory, b, "", true},
		{"shared value", inventory, a, "", false},
		{"shared reference", strings.Replace(inventory, "KEY_B", "KEY_A", 1), b, "", false},
		{"inbound", inventory, b, a, false},
		{"same origin", strings.Replace(inventory, "b.example.invalid", "A.example.invalid:443", 1), b, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("QDIS_NODE_KEY_A", a)
			t.Setenv("QDIS_NODE_KEY_B", tc.second)
			_, _, members, err := parse(tc.raw, &config.Config{DiagnosticNodeKey: tc.inbound})
			if (err == nil) != tc.valid || (tc.valid && len(members) != 2) {
				t.Fatal("unexpected node configuration result")
			}
			if err != nil && (strings.Contains(err.Error(), a) || strings.Contains(err.Error(), b)) {
				t.Fatal("node configuration error disclosed credentials")
			}
		})
	}
}

func TestMissingBundle(t *testing.T) {
	cfg := &config.Config{DiagnosticsJSON: `{"clusters":[{"id":"ops","groups":["ops"],"nodes":[]}]}`}
	if p, err := newPlane(t.Context(), cfg, localFixture(t), nil); p != nil || !errors.Is(err, errMissingBundle) {
		t.Fatal("missing assets must prevent OIDC discovery and console registration")
	}
}

// 两个由 httptest 生成的独立 HTTPS 监听，分别提供签名身份源和待测管理面。
func newSite(t *testing.T, page http.Handler) (*httptest.Server, string) {
	t.Helper()
	id := oidctest.New(t, []string{"ops"})
	mux := http.NewServeMux()
	server := httptest.NewUnstartedServer(mux)
	origin := "https://" + server.Listener.Addr().String()
	configData, err := json.Marshal(map[string]any{
		"origin": origin, "oidc": map[string]any{"issuer": id.URL, "client_id": id.ClientID, "group_claim": "groups"},
		"clients": []map[string]string{{"id": "desktop", "name": "Local desktop", "redirect_uri": origin + "/test/return"}},
		"clusters": []map[string]any{
			{"id": "ops-local", "groups": []string{"ops"}, "nodes": []map[string]string{{"alias": "primary", "role": "master"}}},
			{"id": "ops-vacant", "groups": []string{"ops"}, "nodes": []map[string]string{}},
			{"id": "other", "groups": []string{"other"}, "nodes": []map[string]string{}},
		},
	})
	if err != nil {
		t.Fatal("configuration encoding failed")
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(t.Context(), id.Client), 10*time.Second)
	p, err := newPlane(ctx, &config.Config{DiagnosticsJSON: string(configData), OIDCClientSecret: id.ClientSecret}, localFixture(t), page)
	cancel()
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	p.Mount(mux)
	mux.HandleFunc("GET /test/return", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
	})
	server.Config.WriteTimeout = 10 * time.Second
	server.StartTLS()
	t.Cleanup(server.Close)
	t.Cleanup(p.Close)
	return server, id.URL
}

func TestAdminPlaneSignedLogin(t *testing.T) {
	// 此测试只验证重定向、签名和会话 API，静态资源另行验收。
	site, issuer := newSite(t, http.NotFoundHandler())
	client := site.Client()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client.Jar = jar
	client.Timeout = 10 * time.Second
	client.CheckRedirect = func(r *http.Request, via []*http.Request) error {
		origin := r.URL.Scheme + "://" + r.URL.Host
		if origin == site.URL && r.URL.Path == "/admin/" {
			return http.ErrUseLastResponse
		}
		if (origin != site.URL && origin != issuer) || len(via) > 6 {
			return http.ErrUseLastResponse
		}
		return nil
	}
	get := func(path string, status int) []byte {
		t.Helper()
		res, err := client.Get(site.URL + path)
		if err != nil {
			t.Fatalf("%s: request failed", path)
		}
		defer res.Body.Close()
		if res.StatusCode != status || res.Header.Get("X-QLite-Version") != config.Version || res.Request.URL.Query().Has("error") {
			t.Fatalf("%s: status %d, unexpected redirect or version", path, res.StatusCode)
		}
		data, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal("read test data")
		}
		return data
	}
	get("/admin/api/session", 401)
	get("/admin/login", http.StatusSeeOther)
	var state struct {
		Clusters []struct {
			ID      string `json:"id"`
			Enabled bool   `json:"enabled"`
		} `json:"clusters"`
	}
	if json.Unmarshal(get("/admin/api/session", 200), &state) != nil || len(state.Clusters) != 2 ||
		state.Clusters[0].ID != "ops-local" || state.Clusters[1].ID != "ops-vacant" || state.Clusters[0].Enabled || state.Clusters[1].Enabled {
		t.Fatal("role mapping or default state incorrect")
	}
	get("/admin/api/preview?cluster=other", 403)
	var empty struct {
		Cluster             string
		Expected, Reachable int
		Nodes               []json.RawMessage
		LocalOnly           bool `json:"local_only"`
	}
	if json.Unmarshal(get("/admin/api/preview?cluster=ops-vacant", 200), &empty) != nil ||
		empty.Cluster != "ops-vacant" || empty.Expected != 0 || empty.Reachable != 0 || empty.Nodes == nil || len(empty.Nodes) != 0 || empty.LocalOnly {
		t.Fatal("empty inventory must return an empty array without sampling the local node")
	}
	data := string(get("/admin/api/preview?cluster=ops-local", 200))
	if !strings.Contains(data, `"reachable":1`) || !strings.Contains(data, `"alias":"primary"`) || strings.Contains(data, "127.0.0.1") {
		t.Fatal("bad coverage, alias or unredacted network address")
	}
	t.Run("MCP", func(t *testing.T) { checkGrant(t, client, site.URL) })
}

func TestEmbeddedAssets(t *testing.T) {
	page := web.Handler()
	if page == nil {
		t.Skip("static assets require -tags qdis_web")
	}
	site, _ := newSite(t, page)
	for _, path := range []string{"/admin/", "/admin/app.js", "/admin/app.css"} {
		res, err := site.Client().Get(site.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != 200 || len(data) == 0 || res.Header.Get("X-QLite-Version") != config.Version {
			t.Fatalf("missing asset or version at %s", path)
		}
		if path == "/admin/" && (!strings.Contains(string(data), "/admin/app.js") || !strings.Contains(string(data), "/admin/app.css")) {
			t.Fatal("embedded page missing production asset references")
		}
	}
}

func TestConsoleBrowser(t *testing.T) {
	if os.Getenv("QDIS_BROWSER_TEST") != "1" {
		t.Skip("set QDIS_BROWSER_TEST=1 after installing test/browser dependencies")
	}
	if web.Handler() == nil {
		t.Fatal("browser test requires -tags qdis_web")
	}
	site, issuer := newSite(t, web.Handler())
	u, err := url.Parse(issuer)
	if err != nil || u.Hostname() != "127.0.0.1" {
		t.Fatal("browser fixtures must use loopback")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "console.mjs", site.URL, issuer)
	cmd.Dir = "../../test/browser"
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "QDIS_CHROME=" + os.Getenv("QDIS_CHROME")}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("browser test failed: %v (%s)", err, output)
	} else {
		t.Log(string(output))
	}
}
