package diagnostics

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func ptr[T any](v T) *T { return &v }

func source(s Sample) Source {
	return func(context.Context) (Sample, error) { return s, nil }
}

func sample(role string) Sample {
	return Sample{
		At: time.Now().UTC(), Role: role, Version: "1.18.0-rc1", Ready: ptr(true),
		Epoch: ptr(int64(0)), Offset: ptr(int64(10)), AOFEnabled: true, Fsync: "everysec",
	}
}

func encode(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestValidate(t *testing.T) {
	p := Member{Alias: "primary", Role: master}
	r := Member{Alias: "r", Role: replica, Upstream: p.Alias, URL: "https://r.invalid", Key: rand.Text()}
	if err := Validate([]Member{r, p}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(encode(t, r), r.Key) {
		t.Fatal("member serialized its credential")
	}
	for name, mutate := range map[string]func(*Member){
		"duplicate alias": func(m *Member) { m.Alias = p.Alias },
		"IP alias":        func(m *Member) { m.Alias = "127.0.0.1" },
		"two local":       func(m *Member) { m.URL = "" },
		"role":            func(m *Member) { m.Role = "slave" },
		"second master":   func(m *Member) { m.Role, m.Upstream = master, "" },
		"wrong upstream":  func(m *Member) { m.Upstream = m.Alias },
		"no key":          func(m *Member) { m.Key = "" },
		"header":          func(m *Member) { m.Key += "\r\n" },
	} {
		t.Run(name, func(t *testing.T) {
			m := r
			mutate(&m)
			if err := Validate([]Member{p, m}); err == nil || strings.Contains(err.Error(), r.Key) {
				t.Fatal("expected sanitized configuration error")
			}
		})
	}
	for _, raw := range []string{"http://r.invalid", "https://r.invalid/other", "https://a@r.invalid",
		"https://r.invalid?", "https://r.invalid#", "https://:443", "https://r.invalid:65536"} {
		m := r
		m.URL = raw
		if err := Validate([]Member{p, m}); err == nil || strings.Contains(err.Error(), raw) {
			t.Fatal("expected sanitized origin error")
		}
	}
	if Validate([]Member{r}) == nil || Validate(make([]Member, maxMembers+1)) == nil {
		t.Fatal("missing master or excessive membership accepted")
	}
}

func TestHandler(t *testing.T) {
	key := rand.Text()
	var calls int
	h := Handler(key, func(ctx context.Context) (Sample, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("source without deadline")
		}
		return sample(master), nil
	})
	for _, tc := range []struct {
		method, path string
		headers      []string
		want         int
	}{
		{"GET", SamplePath, nil, 401},
		{"GET", SamplePath, []string{"Bearer " + rand.Text()}, 401},
		{"GET", SamplePath, []string{"Basic " + key}, 401},
		{"GET", SamplePath, []string{"Bearer " + key, "Bearer " + key}, 401},
		{"GET", SamplePath + "?x=1", []string{"Bearer " + key}, 404},
		{"GET", "/", []string{"Bearer " + key}, 404},
		{"POST", SamplePath, []string{"Bearer " + key}, 405},
		{"HEAD", SamplePath, []string{"Bearer " + key}, 405},
		{"GET", SamplePath, []string{"Bearer " + key}, 200},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		for _, header := range tc.headers {
			req.Header.Add("Authorization", header)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), key) {
			t.Errorf("%s %s: got %d, want %d or response not private", tc.method, tc.path, w.Code, tc.want)
		}
	}
	withBody := httptest.NewRequest("GET", SamplePath, strings.NewReader("{}"))
	withBody.Header.Set("Authorization", "Bearer "+key)
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, withBody)
	if resp.Code != http.StatusBadRequest || calls != 1 {
		t.Fatalf("unexpected body response or source calls: %d, %d", resp.Code, calls)
	}
	req := httptest.NewRequest("GET", SamplePath, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	for _, handler := range []http.Handler{
		Handler("", source(sample(master))), Handler(key, nil),
		Handler(key, func(context.Context) (Sample, error) { return Sample{}, errors.New(key) }),
		Handler(key, source(Sample{At: time.Now(), Version: key, Role: master})),
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code < 400 || strings.Contains(w.Body.String(), key) {
			t.Error("disabled or invalid source exposed a response")
		}
	}
}

func TestCollectTLS(t *testing.T) {
	primary, good, bad := sample(master), sample(replica), sample(replica)
	good.Linked, good.Upstream, good.Offset = ptr(true), "p", ptr(int64(4))
	bad.Linked, bad.Upstream = ptr(true), "p"
	key := rand.Text()
	r := httptest.NewTLSServer(Handler(key, source(good)))
	defer r.Close()
	other := httptest.NewTLSServer(Handler(key, source(bad)))
	defer other.Close()
	members := []Member{
		{Alias: "r", Role: replica, Upstream: "p", URL: r.URL, Key: key},
		{Alias: "p", Role: master},
		{Alias: "b", Role: replica, Upstream: "p", URL: other.URL, Key: rand.Text()},
	}
	c := New(r.Client(), source(primary))
	report, err := c.Collect(t.Context(), "cluster-a", members)
	if err != nil {
		t.Fatal(err)
	}
	if report.Expected != 3 || report.Reachable != 2 || len(report.Nodes) != 3 || report.Nodes[2].Status != StatusUnavailable ||
		report.Nodes[2].Sample != nil || report.Nodes[0].LagBytes == nil || *report.Nodes[0].LagBytes != 6 {
		t.Fatalf("wrong coverage or positions: %s", encode(t, report))
	}
	for _, tool := range []string{"", overview, replication, persistence, resources} {
		body := encode(t, report.View(tool))
		if strings.Contains(body, key) || strings.Contains(body, "127.0.0.1") || !strings.Contains(body, `"status":"unavailable"`) {
			t.Errorf("%q: incomplete or unsafe projection", tool)
		}
	}
	members[2].Key = key
	report, err = c.Collect(t.Context(), "cluster-a", members)
	if err != nil || report.Reachable != 3 || report.Nodes[2].LagBytes == nil || *report.Nodes[2].LagBytes != 0 {
		t.Fatal("credential change did not invalidate cached result, or idle replica has lag")
	}
}

func TestUntrustedRemote(t *testing.T) {
	key := rand.Text()
	valid := encode(t, sample(master))
	for _, tc := range []struct {
		name, body string
		code       int
		status     Status
	}{
		{"redirect", "", 302, StatusUnavailable},
		{"timeout", key, 504, StatusTimeout},
		{"failure", key, 500, StatusUnavailable},
		{"oversized", valid + strings.Repeat(" ", maxSampleBytes), 200, StatusInvalid},
		{"trailing object", valid + "{}", 200, StatusInvalid},
		{"unknown field", `{"tenant":"` + key + `",` + valid[1:], 200, StatusInvalid},
		{"duplicate field", `{"role":"replica",` + valid[1:], 200, StatusInvalid},
		{"case variant", strings.Replace(valid, "role", "Role", 1), 200, StatusInvalid},
		{"unicode variant", strings.Replace(valid, "fsync", "fſync", 1), 200, StatusInvalid},
		{"missing flag", strings.Replace(valid, `"aof_enabled":true,`, "", 1), 200, StatusInvalid},
		{"null flag", strings.Replace(valid, `"aof_enabled":true`, `"aof_enabled":null`, 1), 200, StatusInvalid},
		{"version", strings.Replace(valid, "1.18.0-rc1", key, 1), 200, StatusInvalid},
		{"fsync", strings.Replace(valid, "everysec", key, 1), 200, StatusInvalid},
		{"upstream", strings.Replace(valid, `"upstream":""`, `"upstream":"https://r.invalid"`, 1), 200, StatusInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if req.URL.RequestURI() != SamplePath || req.Method != http.MethodGet || req.Header.Get("Authorization") != "Bearer "+key {
					t.Error("unexpected request")
				}
				w.Header().Set("Location", "/other")
				w.WriteHeader(tc.code)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Error(err)
				}
			}))
			defer ts.Close()
			members := []Member{{Alias: "p", Role: master, URL: ts.URL, Key: key}}
			r, err := New(ts.Client(), nil).Collect(t.Context(), "a", members)
			if err != nil || requests.Load() != 1 || r.Nodes[0].Status != tc.status || r.Nodes[0].Sample != nil ||
				r.Reachable != 0 || strings.Contains(encode(t, r), key) {
				t.Error("unexpected status, redirect or unsafe data")
			}
		})
	}
}

func TestReplicationEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, issue string
		change      func(*Sample, *Sample)
		status      Status
	}{
		{"new epoch", "epoch_mismatch", func(_, r *Sample) { r.Epoch = ptr(int64(1)) }, StatusOK},
		{"no epoch", "epoch_unknown", func(p, _ *Sample) { p.Epoch = nil }, StatusOK},
		{"no offset", "offset_unknown", func(_, r *Sample) { r.Offset = nil }, StatusOK},
		{"negative", "", func(_, r *Sample) { r.Offset = ptr(int64(-1)) }, StatusInvalid},
		{"ahead", "offset_ahead", func(_, r *Sample) { r.Offset = ptr(int64(11)) }, StatusOK},
		{"down", "link_down", func(_, r *Sample) { r.Linked = ptr(false) }, StatusOK},
		{"unknown", "link_unknown", func(_, r *Sample) { r.Linked = nil }, StatusOK},
		{"master stale", "master_unavailable", func(p, _ *Sample) { p.At = p.At.Add(-maxAge) }, StatusOK},
		{"replica stale", "", func(_, r *Sample) { r.At = r.At.Add(-maxAge) }, StatusStale},
		{"future", "", func(_, r *Sample) { r.At = r.At.Add(time.Hour) }, StatusInvalid},
		{"skew", "sample_skew", func(_, r *Sample) { r.At = r.At.Add(-maxSkew - time.Second) }, StatusOK},
		{"wrong role", "role_mismatch", func(_, r *Sample) { r.Role, r.Upstream = master, "" }, StatusOK},
		{"wrong upstream", "upstream_mismatch", func(_, r *Sample) { r.Upstream = "unknown" }, StatusInvalid},
		{"no upstream", "upstream_unknown", func(_, r *Sample) { r.Upstream = "" }, StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, r := sample(master), sample(replica)
			r.Linked, r.Upstream = ptr(true), "p"
			tc.change(&p, &r)
			key := rand.Text()
			ts := httptest.NewTLSServer(Handler(key, source(p)))
			defer ts.Close()
			members := []Member{{Alias: "r", Role: replica, Upstream: "p"}, {Alias: "p", Role: master, URL: ts.URL, Key: key}}
			report, err := New(ts.Client(), source(r)).Collect(t.Context(), "a", members)
			if err != nil {
				t.Fatal(err)
			}
			n := report.Nodes[0]
			if n.LagBytes != nil || n.Status != tc.status || (tc.issue != "" && !slices.Contains(n.Issues, tc.issue)) {
				t.Fatalf("unexpected evidence: %s", encode(t, report))
			}
		})
	}
}
