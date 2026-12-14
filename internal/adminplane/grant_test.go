package adminplane

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/oauth2"
)

// 使用已经完成签名登录的浏览器会话走授权流程。MCP 客户端没有 CookieJar。
func checkGrant(t *testing.T, browser *http.Client, origin string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	verifier, state := oauth2.GenerateVerifier(), rand.Text()
	params := url.Values{
		"client_id": {"desktop"}, "redirect_uri": {origin + "/test/return"}, "resource": {origin + "/mcp"},
		"response_type": {"code"}, "scope": {"diagnostics:read"}, "state": {state},
		"code_challenge_method": {"S256"}, "code_challenge": {oauth2.S256ChallengeFromVerifier(verifier)},
	}
	var csrf string
	request := func(method, path string, body url.Values, jsonBody string, status int, out any) *url.URL {
		t.Helper()
		content := "application/json"
		hc := browser
		if body != nil {
			content, jsonBody = "application/x-www-form-urlencoded", body.Encode()
			hc = &http.Client{Transport: browser.Transport, CheckRedirect: browser.CheckRedirect}
		}
		r, err := http.NewRequestWithContext(ctx, method, origin+path, strings.NewReader(jsonBody))
		if err != nil {
			t.Fatal("create test request")
		}
		if method == http.MethodPost {
			r.Header.Set("Content-Type", content)
			if body == nil {
				r.Header.Set("Origin", origin)
				r.Header.Set("X-CSRF-Token", csrf)
			}
		}
		res, err := hc.Do(r)
		if err != nil {
			t.Fatalf("%s: request failed", r.URL.Path)
		}
		defer res.Body.Close()
		if res.StatusCode != status || (out != nil && json.NewDecoder(res.Body).Decode(out) != nil) {
			t.Fatalf("%s: unexpected response (HTTP %d)", r.URL.Path, res.StatusCode)
		}
		if status == http.StatusSeeOther {
			u, err := res.Location()
			if err != nil || u.Path != "/admin/" || u.Query().Get("request") == "" {
				t.Fatal("invalid consent redirect")
			}
			return u
		}
		return nil
	}
	u := request("GET", "/oauth/authorize?"+params.Encode(), nil, "", 303, nil)
	var session struct {
		CSRF    string
		Request struct{ ID string }
	}
	request("GET", "/admin/api/session?"+u.RawQuery, nil, "", 200, &session)
	csrf = session.CSRF
	if session.Request.ID != u.Query().Get("request") || csrf == "" {
		t.Fatal("invalid consent session")
	}
	request("POST", "/admin/api/access", nil, `{"cluster":"ops-local","enabled":true}`, 204, nil)
	var approval struct{ Redirect string }
	request("POST", "/admin/api/consent", nil, `{"request":"`+session.Request.ID+`","allow":true,"cluster":"ops-local"}`, 200, &approval)
	callback, err := url.Parse(approval.Redirect)
	if err != nil || callback.Query().Get("state") != state || callback.Query().Get("iss") != origin {
		t.Fatal("invalid callback")
	}
	form := url.Values{
		"grant_type": {"authorization_code"}, "client_id": params["client_id"], "redirect_uri": params["redirect_uri"],
		"resource": params["resource"], "code": {callback.Query().Get("code")}, "code_verifier": {verifier},
	}
	var auth struct {
		Token string `json:"access_token"`
	}
	request("POST", "/oauth/token", form, "", 200, &auth)
	transport := &oauth2.Transport{Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: auth.Token}), Base: browser.Transport}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	conn, err := mcp.NewClient(&mcp.Implementation{Name: "diagnostic-test", Version: "1"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: origin + "/mcp", HTTPClient: client, DisableStandaloneSSE: true, MaxRetries: -1,
	}, nil)
	if err != nil {
		t.Fatal("MCP initialization failed")
	}
	defer conn.Close()
	list, err := conn.ListTools(ctx, nil)
	if err != nil || len(list.Tools) != 4 {
		t.Fatal("MCP tool discovery failed")
	}
	for _, tool := range list.Tools {
		result, err := conn.CallTool(ctx, &mcp.CallToolParams{Name: tool.Name})
		if err != nil || result.IsError {
			t.Fatalf("%s call failed", tool.Name)
		}
		data, err := json.Marshal(result.StructuredContent)
		text := string(data)
		if err != nil || !strings.Contains(text, `"cluster":"ops-local"`) || !strings.Contains(text, `"local_only":true`) ||
			!strings.Contains(text, `"alias":"primary"`) || strings.Contains(text, "127.0.0.1") || strings.Contains(text, auth.Token) {
			t.Fatalf("%s: invalid scope or unsafe response", tool.Name)
		}
	}
	// SDK 也支持普通 JSON 响应，额外验证实际线路使用 SSE，且同一 POST 在撤销后失效。
	checkStream := func(status int) {
		t.Helper()
		const body = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"cluster_overview","arguments":{}}}`
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/mcp", strings.NewReader(body))
		if err != nil {
			t.Fatal("create stream request")
		}
		r.Header.Set("Accept", "application/json, text/event-stream")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("MCP-Protocol-Version", "2025-06-18")
		res, err := client.Do(r)
		if err != nil {
			t.Fatal("stream request failed")
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status || strings.Contains(string(data), auth.Token) {
			t.Fatalf("unexpected MCP stream response (HTTP %d)", res.StatusCode)
		}
		if status == http.StatusUnauthorized {
			if len(data) != 0 || res.Header.Get("WWW-Authenticate") == "" {
				t.Fatal("revoked request must receive only an authentication challenge")
			}
			return
		}
		media, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
		if err != nil || media != "text/event-stream" || res.Header.Get("Cache-Control") != "no-store, no-transform" {
			t.Fatal("expected an uncached SSE stream")
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			payload, ok := strings.CutPrefix(line, "data:")
			if !ok {
				continue
			}
			var event struct {
				ID     int
				Result struct{ StructuredContent struct{ Cluster string } }
			}
			if json.Unmarshal([]byte(payload), &event) == nil && event.ID == 1 && event.Result.StructuredContent.Cluster == "ops-local" {
				return
			}
		}
		t.Fatal("missing scoped diagnostic event")
	}
	checkStream(http.StatusOK)
	var active struct{ Grants []struct{ ID string } }
	request("GET", "/admin/api/grants?cluster=ops-local", nil, "", 200, &active)
	if len(active.Grants) != 1 {
		t.Fatal("grant missing")
	}
	request("POST", "/admin/api/revoke", nil, `{"cluster":"ops-local","id":"`+active.Grants[0].ID+`"}`, 204, nil)
	checkStream(http.StatusUnauthorized)
	res, err := client.Get(origin + "/mcp")
	if err != nil {
		t.Fatal("revocation check failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatal("revoked access still accepted")
	}
}
