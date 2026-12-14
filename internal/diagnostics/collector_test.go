package diagnostics

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestViewFields(t *testing.T) {
	s := sample(master)
	s.Ready, s.AOFError = ptr(false), ptr(true)
	s.DiskFreeBytes, s.DiskTotalBytes = ptr(int64(0)), ptr(int64(100))
	c := New(nil, source(s))
	r, err := c.Collect(t.Context(), "a", []Member{{Alias: "p", Role: master}})
	if err != nil {
		t.Fatal(err)
	}
	if r.View("other") != nil || encode(t, r.View("")) != encode(t, r) {
		t.Fatal("unexpected preview or unknown tool behavior")
	}
	for _, tc := range []struct {
		tool, fields string
		issues       []string
	}{
		{overview, "at role ready version", []string{"not_ready", "aof_error", "disk_full"}},
		{replication, "at role upstream linked epoch offset bootstraps", []string{}},
		{persistence, "at role aof_enabled fsync rewrite_running aof_error aof_bytes dump_bytes", []string{"aof_error"}},
		{resources, "at role heap_bytes peak_rss_bytes disk_free_bytes disk_total_bytes aof_disk_free_bytes aof_disk_total_bytes tenant_bytes qps evicted load1", []string{"disk_full"}},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			var view struct {
				LocalOnly bool `json:"local_only"`
				Nodes     []struct {
					Sample map[string]json.RawMessage `json:"sample"`
					Issues []string                   `json:"issues"`
				} `json:"nodes"`
			}
			if err := json.Unmarshal([]byte(encode(t, r.View(tc.tool))), &view); err != nil {
				t.Fatal(err)
			}
			want := strings.Fields(tc.fields)
			slices.Sort(want)
			n := view.Nodes[0]
			if !view.LocalOnly || !slices.Equal(slices.Sorted(maps.Keys(n.Sample)), want) || !slices.Equal(n.Issues, tc.issues) {
				t.Fatalf("incorrect evidence: %s", encode(t, view))
			}
			if tc.tool == resources && (string(n.Sample["disk_free_bytes"]) != "0" || string(n.Sample["heap_bytes"]) != "null") {
				t.Fatal("measured zero and unknown must differ")
			}
		})
	}
	s.DiskTotalBytes = ptr(int64(0))
	if !s.normalize() || s.DiskFreeBytes != nil || s.DiskTotalBytes != nil {
		t.Error("zero/zero disk capacity should remain unknown")
	}
}

func TestCacheIsolationAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		c := New(nil, func(context.Context) (Sample, error) {
			calls.Add(1)
			return sample(master), nil
		})
		members := []Member{{Alias: "p", Role: master}}
		get := func(cluster string) Report {
			t.Helper()
			r, err := c.Collect(t.Context(), cluster, members)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		a := get("a")
		*a.Nodes[0].Sample.Offset = 99
		b := get("b")
		a2 := get("a")
		if b.Cluster != "b" || calls.Load() != 2 || !a2.LocalOnly || *a2.Nodes[0].Sample.Offset == 99 {
			t.Fatal("cached data was shared or re-read")
		}
		time.Sleep(cacheTTL)
		if !get("a").SampledAt.After(a.SampledAt) || calls.Load() != 3 {
			t.Error("cache did not expire")
		}
		members[0].Alias = "new"
		if get("a").Nodes[0].Alias != "new" || calls.Load() != 4 {
			t.Error("cache crossed membership change")
		}
		members = nil
		if empty := get("a"); empty.Expected != 0 || empty.Nodes == nil || len(empty.Nodes) != 0 {
			t.Error("empty inventory must produce an empty list")
		}
	})
}

func TestCoalesceAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		c := New(nil, func(ctx context.Context) (Sample, error) {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return Sample{}, ctx.Err()
			case <-release:
				return sample(master), nil
			}
		})
		members := []Member{{Alias: "p", Role: master}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := c.Collect(ctx, "a", members); !errors.Is(err, context.Canceled) {
				t.Error("leader cancellation lost")
			}
		})
		synctest.Wait()
		for range 12 {
			wg.Go(func() {
				r, err := c.Collect(t.Context(), "a", members)
				if err != nil || r.Reachable != 1 {
					t.Error("waiter did not recover after leader cancellation")
				}
			})
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		close(release)
		wg.Wait()
		if calls.Load() != 2 {
			t.Fatalf("expected canceled request and one retry, got %d", calls.Load())
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBoundedCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var active, peak atomic.Int32
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			n := active.Add(1)
			defer active.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			<-req.Context().Done()
			return nil, req.Context().Err()
		})}
		members := []Member{{Alias: "p", Role: master}}
		for i := range maxMembers - 1 {
			members = append(members, Member{Alias: fmt.Sprintf("r%d", i), Role: replica, Upstream: "p",
				URL: fmt.Sprintf("https://r%d.invalid", i), Key: rand.Text()})
		}
		start := time.Now()
		r, err := New(client, source(sample(master))).Collect(t.Context(), "a", members)
		if err != nil || time.Since(start) != collectionTimeout || active.Load() != 0 || peak.Load() != maxConcurrent {
			t.Fatalf("invalid limits: duration=%s active=%d peak=%d err=%v", time.Since(start), active.Load(), peak.Load(), err)
		}
		if r.Reachable != 1 || len(r.Nodes) != maxMembers || slices.ContainsFunc(r.Nodes[1:], func(n Node) bool {
			return n.Status != StatusTimeout || n.Sample != nil || n.LagBytes != nil
		}) {
			t.Error("lost or misclassified stalled nodes")
		}
	})
}
