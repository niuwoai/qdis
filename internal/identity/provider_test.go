package identity

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"

	"qlite-redis/internal/identity/oidctest"
)

const (
	callback = "https://console.test/admin/callback"
	state    = "test-state"
	nonce    = "test-nonce"
)

func config(idp *oidctest.Provider) Config {
	return Config{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: callback, GroupClaim: "groups",
	}
}

func discover(t *testing.T, idp *oidctest.Provider, cfg Config) *Provider {
	t.Helper()
	p, err := New(oidc.ClientContext(t.Context(), idp.Client), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// 通过真实 GET 取得授权码，在跳转到合成回调域名前停止。
func authorize(t *testing.T, idp *oidctest.Provider, p *Provider, verifier string) string {
	t.Helper()
	browser := &http.Client{Transport: idp.Client.Transport, Timeout: requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := browser.Get(p.LoginURL(state, nonce, verifier))
	if err != nil {
		t.Fatal("authorization request failed")
	}
	defer resp.Body.Close()
	location, err := resp.Location()
	if err != nil || resp.StatusCode != http.StatusFound || location.Query().Get("state") != state || location.Query().Get("code") == "" {
		t.Fatal("invalid authorization redirect")
	}
	code := location.Query().Get("code")
	location.RawQuery = ""
	if location.String() != callback {
		t.Fatal("unexpected callback")
	}
	return code
}

func TestLogin(t *testing.T) {
	groups := []string{"ops", "audit"}
	idp := oidctest.New(t, groups)
	cfg := config(idp)
	cfg.Scopes = []string{"profile", "openid", "groups", "profile"}
	p := discover(t, idp, cfg)
	verifier := oauth2.GenerateVerifier()
	login, err := url.Parse(p.LoginURL(state, nonce, verifier))
	if err != nil {
		t.Fatal("invalid login URL")
	}
	challenge := sha256.Sum256([]byte(verifier))
	q := login.Query()
	if q.Get("scope") != "openid profile groups" || q.Get("nonce") != nonce || q.Get("state") != state ||
		q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") != base64.RawURLEncoding.EncodeToString(challenge[:]) ||
		strings.Contains(login.String(), verifier) || strings.Contains(login.String(), cfg.ClientSecret) {
		t.Fatal("incorrect or sensitive authorization parameters")
	}
	code := authorize(t, idp, p, verifier)
	got, err := p.Exchange(t.Context(), code, nonce, verifier)
	if err != nil {
		t.Fatal(err)
	}
	wantID := sha256.Sum256([]byte(idp.URL + "\x00test-subject"))
	if got.ID != hex.EncodeToString(wantID[:]) || !slices.Equal(got.Groups, groups) || !got.Expires.After(time.Now()) {
		t.Fatal("unexpected principal")
	}
	if _, err := p.Exchange(t.Context(), code, nonce, verifier); err == nil || strings.Contains(err.Error(), "invalid grant") || strings.Contains(err.Error(), code) {
		t.Fatal("replayed code accepted or upstream error exposed")
	}
	if _, err := p.Exchange(t.Context(), authorize(t, idp, p, verifier), nonce, oauth2.GenerateVerifier()); err == nil {
		t.Fatal("accepted incorrect PKCE verifier")
	}
	if p.LoginURL("", nonce, verifier) != "" || p.LoginURL(state, "", verifier) != "" || p.LoginURL(state, nonce, "short") != "" {
		t.Fatal("accepted missing state, nonce or malformed verifier")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Exchange(ctx, authorize(t, idp, p, verifier), nonce, verifier); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestBrowserCallback(t *testing.T) {
	app := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/admin/callback" || r.URL.Query().Get("state") != state {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer app.Close()
	idp := oidctest.NewWithOptions(t, nil, oidctest.Options{Discovery: func(m map[string]any) {
		m["token_endpoint_auth_methods_supported"] = []string{"client_secret_post"}
	}})
	cfg := config(idp)
	cfg.RedirectURL = app.URL + "/admin/callback"
	p := discover(t, idp, cfg)
	verifier := oauth2.GenerateVerifier()
	// 两个本地 httptest 服务使用相同的测试证书，浏览器可直接跟随跳转。
	browser := &http.Client{Transport: idp.Client.Transport, Timeout: requestTimeout}
	resp, err := browser.Get(p.LoginURL(state, nonce, verifier))
	if err != nil {
		t.Fatal("browser redirect failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatal("callback rejected")
	}
	if _, err := p.Exchange(t.Context(), resp.Request.URL.Query().Get("code"), nonce, verifier); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidToken(t *testing.T) {
	for _, tc := range []struct {
		name   string
		claims func(map[string]any)
		token  func(map[string]any)
	}{
		{"wrong issuer", func(c map[string]any) { c["iss"] = "https://other.test" }, nil},
		{"missing subject", func(c map[string]any) { delete(c, "sub") }, nil},
		{"wrong audience", func(c map[string]any) { c["aud"] = "other" }, nil},
		{"wrong azp", func(c map[string]any) { c["azp"] = "other" }, nil},
		{"null azp", func(c map[string]any) { c["azp"] = nil }, nil},
		{"missing azp", func(c map[string]any) { c["aud"] = []any{c["aud"], "other"} }, nil},
		{"multiple audiences wrong azp", func(c map[string]any) { c["aud"], c["azp"] = []any{c["aud"], "other"}, "other" }, nil},
		{"wrong nonce", func(c map[string]any) { c["nonce"] = "other" }, nil},
		{"missing nonce", func(c map[string]any) { delete(c, "nonce") }, nil},
		{"missing iat", func(c map[string]any) { delete(c, "iat") }, nil},
		{"quoted iat", func(c map[string]any) { c["iat"] = strconv.FormatInt(time.Now().Unix(), 10) }, nil},
		{"null audience entry", func(c map[string]any) { c["azp"], c["aud"] = c["aud"], []any{c["aud"], nil} }, nil},
		{"future iat", func(c map[string]any) { c["iat"] = time.Now().Add(3 * time.Minute).Unix() }, nil},
		{"stale iat", func(c map[string]any) { c["iat"] = time.Now().Add(-time.Hour).Unix() }, nil},
		{"missing expiry", func(c map[string]any) { delete(c, "exp") }, nil},
		{"expired", func(c map[string]any) { c["exp"] = time.Now().Add(-time.Minute).Unix() }, nil},
		{"expiry before issue", func(c map[string]any) {
			c["iat"], c["exp"] = time.Now().Add(45*time.Second).Unix(), time.Now().Add(30*time.Second).Unix()
		}, nil},
		{"missing ID token", nil, func(m map[string]any) { delete(m, "id_token") }},
		{"invalid signature", nil, func(m map[string]any) {
			jwt := m["id_token"].(string)
			m["id_token"] = jwt[:strings.LastIndexByte(jwt, '.')+1] + base64.RawURLEncoding.EncodeToString(make([]byte, 64))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idp := oidctest.NewWithOptions(t, []string{"ops"}, oidctest.Options{Claims: tc.claims, Token: tc.token})
			p := discover(t, idp, config(idp))
			verifier := oauth2.GenerateVerifier()
			got, err := p.Exchange(t.Context(), authorize(t, idp, p, verifier), nonce, verifier)
			if !errors.Is(err, errToken) || got.ID != "" || len(got.Groups) != 0 || !got.Expires.IsZero() {
				t.Fatal("invalid token did not fail closed")
			}
		})
	}
}

func TestGroupClaim(t *testing.T) {
	for _, tc := range []struct {
		name, claim string
		claims      map[string]any
		want        []string
	}{
		{"missing", "groups", nil, nil},
		{"unconfigured", "", map[string]any{"groups": []string{"ops"}}, nil},
		{"string", "groups", map[string]any{"groups": "ops"}, nil},
		{"mixed", "groups", map[string]any{"groups": []any{"ops", 1}}, nil},
		{"null element", "groups", map[string]any{"groups": []any{"ops", nil}}, nil},
		{"case sensitive", "groups", map[string]any{"Groups": []string{"ops"}}, nil},
		{"nested", "org.roles", map[string]any{"org": map[string]any{"roles": []string{"ops"}}}, nil},
		{"literal key", "org.roles", map[string]any{"org.roles": []string{"ops"}}, []string{"ops"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exp := time.Now().Add(2 * time.Minute).Unix()
			idp := oidctest.NewWithOptions(t, nil, oidctest.Options{Claims: func(c map[string]any) {
				c["azp"], c["aud"], c["exp"] = c["aud"], []any{c["aud"], "other"}, exp
				for k, v := range tc.claims {
					c[k] = v
				}
			}})
			cfg := config(idp)
			cfg.GroupClaim = tc.claim
			p := discover(t, idp, cfg)
			verifier := oauth2.GenerateVerifier()
			got, err := p.Exchange(t.Context(), authorize(t, idp, p, verifier), nonce, verifier)
			if err != nil || got.ID == "" || got.Expires.Unix() != exp || !slices.Equal(got.Groups, tc.want) {
				t.Fatalf("unexpected identity or groups: %v", err)
			}
		})
	}
}

func TestDiscovery(t *testing.T) {
	for _, key := range []string{"issuer", "authorization_endpoint", "token_endpoint", "jwks_uri", "code_challenge_methods_supported", "token_endpoint_auth_methods_supported"} {
		t.Run(key, func(t *testing.T) {
			idp := oidctest.NewWithOptions(t, nil, oidctest.Options{Discovery: func(m map[string]any) {
				switch key {
				case "issuer":
					m[key] = "https://mismatch.test"
				case "code_challenge_methods_supported":
					m[key] = []string{"plain"}
				case "token_endpoint_auth_methods_supported":
					m[key] = []string{"none"}
				default:
					m[key] = "http://insecure.test"
				}
			}})
			if _, err := New(oidc.ClientContext(t.Context(), idp.Client), config(idp)); err == nil || strings.Contains(err.Error(), idp.URL) {
				t.Fatal("accepted unsafe discovery metadata or exposed issuer")
			}
		})
	}
}

func TestConfig(t *testing.T) {
	idp := oidctest.New(t, nil)
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"issuer", func(c *Config) { c.Issuer = strings.Replace(c.Issuer, "https:", "http:", 1) }},
		{"callback", func(c *Config) { c.RedirectURL = "http://127.0.0.1/callback" }},
		{"fragment", func(c *Config) { c.RedirectURL += "#fragment" }},
		{"client", func(c *Config) { c.ClientID = "" }},
		{"secret", func(c *Config) { c.ClientSecret = "" }},
		{"scope", func(c *Config) { c.Scopes = []string{"bad scope"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config(idp)
			tc.change(&cfg)
			if _, err := New(oidc.ClientContext(t.Context(), idp.Client), cfg); err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}

func TestDiscoveryDoesNotFollowRedirects(t *testing.T) {
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/openid-configuration" {
			t.Error("followed discovery redirect")
			return
		}
		http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
	}))
	defer s.Close()
	cfg := config(oidctest.New(t, nil))
	cfg.Issuer = s.URL
	if _, err := New(oidc.ClientContext(t.Context(), s.Client()), cfg); err == nil {
		t.Fatal("unexpected discovery success")
	}
}
