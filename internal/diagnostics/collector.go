package diagnostics

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

const (
	collectionTimeout = 5 * time.Second
	cacheTTL          = 2 * time.Second
	maxEntries        = 64
)

type Collector struct {
	client *http.Client
	local  Source
	slots  chan struct{}
	mu     sync.Mutex
	cache  map[[sha256.Size]byte]*entry
}

type entry struct {
	pending chan struct{}
	until   time.Time
	data    []byte // 每次读取独立解码，调用方修改报告不会影响后续投影。
}

func New(client *http.Client, local Source) *Collector {
	return &Collector{
		client: sampleClient(client), local: local, slots: make(chan struct{}, maxConcurrent),
		cache: make(map[[sha256.Size]byte]*entry),
	}
}

// 令牌轮换、清单顺序或授权范围变化时不得复用旧报告。缓存不保留原始凭据。
func cacheKey(cluster string, members []Member) [sha256.Size]byte {
	h := sha256.New()
	fmt.Fprint(h, cluster)
	for _, m := range members {
		fmt.Fprintf(h, "\x00%s\x00%s\x00%s\x00%s\x00%s", m.Alias, m.URL, m.Role, m.Upstream, m.Key)
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// Collect 合并同一清单的并发读取。首个请求取消时，等待方仍能自行重试。
func (c *Collector) Collect(ctx context.Context, cluster string, members []Member) (Report, error) {
	if !ValidAlias(cluster) {
		return Report{}, errors.New("diagnostics: invalid cluster alias")
	}
	if err := Validate(members); err != nil {
		return Report{}, err
	}
	key := cacheKey(cluster, members)
	localOnly := len(members) == 1 && members[0].URL == ""
	for {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		c.mu.Lock()
		e := c.cache[key]
		if e != nil && e.pending != nil {
			wait := e.pending
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return Report{}, ctx.Err()
			case <-wait:
				continue
			}
		}
		if e != nil && time.Now().Before(e.until) {
			c.mu.Unlock()
			var report Report
			if err := json.Unmarshal(e.data, &report); err != nil {
				return Report{}, fmt.Errorf("diagnostics: decode cached report: %w", err)
			}
			return report, nil
		}
		if len(c.cache) >= maxEntries {
			for k, old := range c.cache {
				if old.pending == nil {
					delete(c.cache, k)
					break
				}
			}
			if len(c.cache) >= maxEntries {
				c.mu.Unlock()
				return Report{}, errors.New("diagnostics: collection capacity exhausted")
			}
		}
		e = &entry{pending: make(chan struct{})}
		c.cache[key] = e
		c.mu.Unlock()

		report := c.collect(ctx, cluster, members)
		report.LocalOnly = localOnly
		data, err := json.Marshal(report)
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		c.mu.Lock()
		close(e.pending)
		e.pending = nil
		if err != nil {
			delete(c.cache, key)
			c.mu.Unlock()
			return Report{}, fmt.Errorf("diagnostics: collect report: %w", err)
		}
		e.data, e.until = data, report.SampledAt.Add(cacheTTL)
		for _, n := range report.Nodes {
			if n.Status == StatusOK && n.Sample.At.Add(maxAge).Before(e.until) {
				e.until = n.Sample.At.Add(maxAge)
			}
		}
		c.mu.Unlock()
		return report, nil
	}
}

func (c *Collector) collect(parent context.Context, cluster string, members []Member) Report {
	ctx, cancel := context.WithTimeout(parent, collectionTimeout)
	defer cancel()
	r := Report{Cluster: cluster, Expected: len(members), Nodes: make([]Node, len(members))}
	var wg sync.WaitGroup
	var primary *Node
	for i, m := range members {
		n := &r.Nodes[i]
		*n = Node{Alias: m.Alias, ExpectedRole: m.Role, Status: StatusTimeout, Issues: []string{}}
		if m.Role == master {
			primary = n
		}
		select {
		case <-ctx.Done():
			continue
		case c.slots <- struct{}{}:
		}
		wg.Go(func() {
			defer func() { <-c.slots }()
			if ctx.Err() != nil {
				return
			}
			request, stop := context.WithTimeout(ctx, nodeTimeout)
			defer stop()
			s, status := c.read(request, m)
			n.Status = status
			if status != StatusOK {
				return
			}
			if !s.normalize() || s.At.After(time.Now().Add(maxSkew)) {
				n.Status = StatusInvalid
				return
			}
			if s.Upstream != "" && s.Upstream != m.Upstream {
				n.Status, n.Issues = StatusInvalid, []string{"upstream_mismatch"}
				return
			}
			n.Sample = &s
		})
	}
	wg.Wait()
	r.SampledAt = time.Now().UTC()
	// 先统一判定新鲜度，再比较主从，避免依赖清单顺序。
	for i := range r.Nodes {
		n := &r.Nodes[i]
		if n.Sample != nil {
			r.Reachable++
			if r.SampledAt.Sub(n.Sample.At) >= maxAge {
				n.Status = StatusStale
			}
		}
	}
	for i := range r.Nodes {
		n := &r.Nodes[i]
		if n.Status == StatusOK {
			n.assess(primary)
		}
	}
	return r
}

func (n *Node) assess(primary *Node) {
	s := n.Sample
	if s.Ready != nil && !*s.Ready {
		n.Issues = append(n.Issues, "not_ready")
	}
	if s.AOFError != nil && *s.AOFError {
		n.Issues = append(n.Issues, "aof_error")
	}
	if s.DiskTotalBytes != nil && s.DiskFreeBytes != nil && *s.DiskFreeBytes == 0 {
		n.Issues = append(n.Issues, "disk_full")
	}
	if s.AOFTotalBytes != nil && s.AOFFreeBytes != nil && *s.AOFFreeBytes == 0 {
		n.Issues = append(n.Issues, "aof_disk_full")
	}
	if s.Role != n.ExpectedRole {
		n.Issues = append(n.Issues, "role_mismatch")
	} else if s.Role == replica {
		if reason := n.compare(primary); reason != "" {
			n.Issues = append(n.Issues, reason)
		}
	}
}

// 不用最后写入时间推断滞后；副本位点更靠前时也不能将差值截断为零。
func (n *Node) compare(primary *Node) string {
	s, p := n.Sample, primary.Sample
	switch {
	case s.Linked == nil:
		return "link_unknown"
	case !*s.Linked:
		return "link_down"
	case s.Upstream != primary.Alias:
		return "upstream_unknown"
	case primary.Status != StatusOK || p.Role != master:
		return "master_unavailable"
	case s.At.Sub(p.At).Abs() > maxSkew:
		return "sample_skew"
	case s.Epoch == nil || p.Epoch == nil:
		return "epoch_unknown"
	case *s.Epoch != *p.Epoch:
		return "epoch_mismatch"
	case s.Offset == nil || p.Offset == nil:
		return "offset_unknown"
	case *s.Offset > *p.Offset:
		return "offset_ahead"
	}
	lag := *p.Offset - *s.Offset
	n.LagBytes = &lag
	return ""
}
