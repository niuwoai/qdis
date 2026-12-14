package console

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// 只替代已核验的身份断言，不模拟或跳过任何控制台和 OAuth 校验。
type testIdentity struct {
	id     string
	groups []string
}

func (id testIdentity) LoginURL(state, nonce, verifier string) string {
	if nonce == "" || verifier == "" || nonce == state || verifier == nonce {
		return ""
	}
	return "https://identity.invalid/?state=" + url.QueryEscape(state)
}

func (id testIdentity) Exchange(_ context.Context, code, nonce, verifier string) (Principal, error) {
	if code == "" || nonce == "" || verifier == "" {
		return Principal{}, errors.New("incomplete exchange")
	}
	return Principal{ID: id.id, Groups: id.groups, Expires: time.Now().Add(time.Hour)}, nil
}

type browser struct {
	t       *testing.T
	server  *Server
	client  *http.Client
	id      testIdentity
	app     Client
	csrf    string
	pending string
}

func newBrowser(t *testing.T, groups []string, read ReadFunc) *browser {
	t.Helper()
	mux := http.NewServeMux()
	ts := httptest.NewUnstartedServer(mux)
	origin := "https://" + ts.Listener.Addr().String()
	b := &browser{t: t, id: testIdentity{id: randomID(), groups: groups}, app: Client{ID: "desktop", Name: "Test client", Redirect: "http://127.0.0.1:9876/return"}}
	if read == nil {
		read = func(_ context.Context, cluster, tool string) (json.RawMessage, error) {
			return json.Marshal(map[string]string{"cluster": cluster, "tool": tool})
		}
	}
	cfg := Config{Origin: origin, Groups: map[string][]string{"alpha": {"ops"}, "beta": {"other"}}, Clients: []Client{b.app}}
	var err error
	b.server, err = New(cfg, b.id, read, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	b.server.Mount(mux)
	ts.Config.WriteTimeout = 10 * time.Second
	ts.StartTLS()
	t.Cleanup(ts.Close)
	t.Cleanup(b.server.Close)
	b.client = ts.Client()
	b.client.Timeout = 25 * time.Second
	b.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	b.client.Jar, err = cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (b *browser) do(method, path, body, bearer string, status int, out any) http.Header {
	b.t.Helper()
	r, err := http.NewRequest(method, b.server.origin+path, strings.NewReader(body))
	if err != nil {
		b.t.Fatal("invalid test request")
	}
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", b.server.origin)
		r.Header.Set("X-CSRF-Token", b.csrf)
		if path == "/oauth/token" {
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
	}
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := b.client.Do(r)
	if err != nil {
		b.t.Fatal("test request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		b.t.Fatalf("%s %s: HTTP %d, want %d", method, r.URL.Path, resp.StatusCode, status)
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		b.t.Fatal("missing no-store")
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			b.t.Fatal("invalid response JSON")
		}
	} else if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		b.t.Fatal("read response")
	}
	return resp.Header
}

func (b *browser) get(path string, status int, out any) http.Header {
	b.t.Helper()
	return b.do("GET", path, "", "", status, out)
}

func (b *browser) post(path, body string, status int, out any) {
	b.t.Helper()
	b.do("POST", "/admin/api/"+path, body, "", status, out)
}

func (b *browser) login() []clusterAccess {
	b.t.Helper()
	h := b.get("/admin/login?request="+b.pending, 303, nil)
	u, err := url.Parse(h.Get("Location"))
	if err != nil || u.Query().Get("state") == "" {
		b.t.Fatal("missing login state")
	}
	callback := callbackPath + "?code=" + randomID() + "&state=" + u.Query().Get("state")
	h = b.get(callback, 303, nil)
	if strings.Contains(h.Get("Location"), "error") {
		b.t.Fatal("unexpected login failure")
	}
	if b.get(callback, 303, nil).Get("Location") != consolePath+"?error=login" {
		b.t.Fatal("replayed login accepted")
	}
	var session struct {
		CSRF     string          `json:"csrf"`
		Clusters []clusterAccess `json:"clusters"`
	}
	b.get("/admin/api/session?request="+b.pending, 200, &session)
	if session.CSRF == "" {
		b.t.Fatal("missing CSRF")
	}
	b.csrf = session.CSRF
	return session.Clusters
}

func (b *browser) begin(verifier string) url.Values {
	b.t.Helper()
	v := url.Values{
		"client_id": {b.app.ID}, "redirect_uri": {b.app.Redirect}, "response_type": {"code"}, "scope": {scope},
		"resource": {b.server.origin + resourcePath}, "code_challenge_method": {"S256"}, "code_challenge": {digest(verifier)}, "state": {randomID()},
	}
	h := b.get("/oauth/authorize?"+v.Encode(), 303, nil)
	u, err := url.Parse(h.Get("Location"))
	if err != nil || u.Path != consolePath || u.Query().Get("request") == "" {
		b.t.Fatal("missing consent request")
	}
	b.pending = u.Query().Get("request")
	return v
}

func (b *browser) approve() url.Values {
	b.t.Helper()
	verifier := randomID()
	v := b.begin(verifier)
	if b.csrf == "" {
		b.login()
	}
	body := `{"request":"` + b.pending + `","cluster":"alpha","allow":true}`
	b.post("consent", body, 403, nil) // 关闭时不得签发授权码
	b.post("access", `{"cluster":"alpha","enabled":true}`, 204, nil)
	var response struct{ Redirect string }
	b.post("consent", body, 200, &response)
	b.post("consent", body, 410, nil)
	u, err := url.Parse(response.Redirect)
	if err != nil || u.Query().Get("state") != v.Get("state") || u.Query().Get("code") == "" || u.Query().Get("iss") != b.server.origin {
		b.t.Fatal("invalid OAuth callback")
	}
	return url.Values{
		"grant_type": {"authorization_code"}, "client_id": {b.app.ID}, "redirect_uri": {b.app.Redirect},
		"code": {u.Query().Get("code")}, "code_verifier": {verifier}, "resource": {v.Get("resource")},
	}
}

func (b *browser) grant() string {
	b.t.Helper()
	v := b.approve()
	var result struct {
		Token string `json:"access_token"`
		Scope string `json:"scope"`
	}
	b.do("POST", "/oauth/token", v.Encode(), "", 200, &result)
	b.do("POST", "/oauth/token", v.Encode(), "", 400, nil)
	if result.Token == "" || result.Scope != scope {
		b.t.Fatal("missing scoped grant")
	}
	return result.Token
}

func TestSessionAndGroupIsolation(t *testing.T) {
	b := newBrowser(t, []string{"ops"}, nil)
	b.get("/admin/api/session", 401, nil)
	b.get("/admin/login", 303, nil)
	h := b.get(callbackPath+"?code="+randomID()+"&state="+randomID(), 303, nil)
	if h.Get("Location") != consolePath+"?error=login" {
		t.Fatal("accepted mismatched state")
	}
	b.get("/admin/api/session", 401, nil)
	allowed := b.login()
	if len(allowed) != 1 || allowed[0].ID != "alpha" || allowed[0].Enabled {
		t.Fatal("invalid default cluster access")
	}
	b.get("/admin/api/preview?cluster=alpha", 200, nil)
	b.get("/admin/api/preview?cluster=beta", 403, nil)
	b.post("access", `{"cluster":"beta","enabled":true}`, 403, nil)
	b.csrf = randomID()
	b.post("access", `{"cluster":"alpha","enabled":true}`, 403, nil)
	b.get(resourcePath, 401, nil)
	guest := newBrowser(t, nil, nil)
	if len(guest.login()) != 0 {
		t.Fatal("missing claims must not grant access")
	}
	guest.get("/admin/api/grants?cluster=alpha", 403, nil)
}

func TestOAuthBinding(t *testing.T) {
	for _, field := range []string{"resource", "code_verifier", "client_id", "redirect_uri", "scope"} {
		t.Run(field, func(t *testing.T) {
			b := newBrowser(t, []string{"ops"}, nil)
			v := b.approve()
			v.Set(field, randomID())
			b.do("POST", "/oauth/token", v.Encode(), "", 400, nil)
		})
	}
	b := newBrowser(t, []string{"ops"}, nil)
	v := b.begin(randomID())
	v.Set("redirect_uri", "https://unregistered.invalid/return")
	b.get("/oauth/authorize?"+v.Encode(), 400, nil)
	b.login()
	var denied struct{ Redirect string }
	b.post("consent", `{"request":"`+b.pending+`","allow":false}`, 200, &denied)
	if !strings.Contains(denied.Redirect, "error=access_denied") || strings.Contains(denied.Redirect, "code=") {
		t.Fatal("invalid consent refusal")
	}
}

func TestGrantInvalidation(t *testing.T) {
	for _, action := range []string{"manual", "disable", "logout", "subject", "restart"} {
		t.Run(action, func(t *testing.T) {
			b := newBrowser(t, []string{"ops"}, nil)
			token := b.grant()
			b.do("GET", resourcePath, "", token, 405, nil)
			var list struct{ Grants []grantInfo }
			b.get("/admin/api/grants?cluster=alpha", 200, &list)
			if len(list.Grants) != 1 || list.Grants[0].Used != nil || list.Grants[0].ID == token {
				t.Fatal("bad grant summary")
			}
			b.do("GET", resourcePath, "", list.Grants[0].ID, 401, nil)
			switch action {
			case "manual":
				b.post("revoke", `{"cluster":"alpha","id":"`+list.Grants[0].ID+`"}`, 204, nil)
			case "disable":
				b.post("access", `{"cluster":"alpha","enabled":false}`, 204, nil)
				b.post("access", `{"cluster":"alpha","enabled":true}`, 204, nil)
			case "logout":
				b.post("logout", `{}`, 204, nil)
			case "subject":
				b.server.RevokeSubject(b.id.id)
			case "restart":
				b.server.Close()
			}
			b.do("GET", resourcePath, "", token, 401, nil)
		})
	}
}
