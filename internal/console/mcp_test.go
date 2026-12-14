package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (b *browser) connect(token string) *mcp.ClientSession {
	b.t.Helper()
	hc := &http.Client{Timeout: 25 * time.Second, Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		copy := r.Clone(r.Context())
		copy.Header.Set("Authorization", "Bearer "+token)
		return b.client.Transport.RoundTrip(copy)
	})}
	client := mcp.NewClient(&mcp.Implementation{Name: "integration-test", Version: "1"}, nil)
	conn, err := client.Connect(b.t.Context(), &mcp.StreamableClientTransport{
		Endpoint: b.server.origin + resourcePath, HTTPClient: hc, DisableStandaloneSSE: true, MaxRetries: -1,
	}, nil)
	if err != nil {
		b.t.Fatal("MCP connection failed")
	}
	b.t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			b.t.Error("close client session")
		}
	})
	return conn
}

func TestReadOnlyTools(t *testing.T) {
	b := newBrowser(t, []string{"ops"}, nil)
	if !strings.Contains(b.get(resourcePath, 401, nil).Get("WWW-Authenticate"), b.server.origin+protectedPath) {
		t.Fatal("missing resource discovery")
	}
	b.get(protectedPath, 200, nil)
	b.get(metadataPath, 200, nil)
	conn := b.connect(b.grant())
	list, err := conn.ListTools(t.Context(), nil)
	if err != nil || len(list.Tools) != 4 {
		t.Fatal("unexpected tool list")
	}
	for _, tool := range list.Tools {
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
			t.Fatal("missing read-only annotation")
		}
		out, err := conn.CallTool(t.Context(), &mcp.CallToolParams{Name: tool.Name, Arguments: map[string]string{}})
		if err != nil || out.IsError {
			t.Fatalf("tool call failed: %s", tool.Name)
		}
		data, ok := out.StructuredContent.(map[string]any)
		if !ok || data["cluster"] != "alpha" || data["tool"] != tool.Name {
			t.Fatal("tool returned wrong scope")
		}
	}
	var grants struct{ Grants []grantInfo }
	b.get("/admin/api/grants?cluster=alpha", 200, &grants)
	if len(grants.Grants) != 1 || grants.Grants[0].Used == nil {
		t.Fatal("missing time of last diagnostic call")
	}
	out, err := conn.CallTool(t.Context(), &mcp.CallToolParams{Name: Overview, Arguments: map[string]string{"cluster": "beta"}})
	if err == nil && !out.IsError {
		t.Fatal("tool accepted client-selected cluster")
	}
}

func TestRevokeInFlight(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	b := newBrowser(t, []string{"ops"}, func(ctx context.Context, cluster, tool string) (json.RawMessage, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		return nil, ctx.Err()
	})
	conn := b.connect(b.grant())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	returned := make(chan bool, 1)
	go func() {
		out, err := conn.CallTool(ctx, &mcp.CallToolParams{Name: Overview})
		returned <- err != nil || out.IsError
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("tool did not start")
	}
	// 模拟其他采集占满剩余名额，关闭操作必须可以直接中断当前请求。
	for i := 1; i < cap(b.server.slots); i++ {
		b.server.slots <- struct{}{}
	}
	b.get("/admin/api/preview?cluster=alpha", 429, nil)
	b.post("access", `{"cluster":"alpha","enabled":false}`, 204, nil)
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("revocation failed to cancel source")
	}
	select {
	case failed := <-returned:
		if !failed {
			t.Fatal("client received a successful response after revocation")
		}
	case <-ctx.Done():
		t.Fatal("tool did not exit after revocation")
	}
}

func TestStreamOutlivesControlTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a response past the 10s control API deadline")
	}
	b := newBrowser(t, []string{"ops"}, func(ctx context.Context, cluster, tool string) (json.RawMessage, error) {
		select {
		case <-time.After(11 * time.Second):
			return json.RawMessage(`{"expected":1}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	conn := b.connect(b.grant())
	out, err := conn.CallTool(t.Context(), &mcp.CallToolParams{Name: Overview})
	if err != nil || out.IsError {
		t.Fatal("stream did not survive regular write deadline")
	}
}

func TestOriginAndHost(t *testing.T) {
	b := newBrowser(t, []string{"ops"}, nil)
	for _, field := range []string{"Origin", "Host"} {
		t.Run(field, func(t *testing.T) {
			r := httptest.NewRequest("GET", b.server.origin+resourcePath, nil)
			if field == "Host" {
				r.Host = "untrusted.invalid"
			} else {
				r.Header.Set(field, "https://untrusted.invalid")
			}
			w := httptest.NewRecorder()
			b.server.ServeHTTP(w, r)
			if w.Code != http.StatusForbidden {
				t.Fatalf("%s: status %d", field, w.Code)
			}
		})
	}
}
