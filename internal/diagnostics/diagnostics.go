// Package diagnostics 从受信成员清单生成 Web 和 MCP 共享的只读诊断报告。
package diagnostics

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	master  = "master"
	replica = "replica"

	maxMembers = 32
	maxOrigin  = 512
	maxAge     = 15 * time.Second
	maxSkew    = 2 * time.Second
)

var (
	aliasPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	fieldPattern   = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	versionPattern = regexp.MustCompile(`^v?[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}(-rc[0-9]{1,4})?$`)
	keyPattern     = regexp.MustCompile(`^[A-Za-z0-9._~+/\-]+=*$`)
)

type Member struct {
	Alias    string `json:"alias"`
	URL      string `json:"url"`
	Role     string `json:"role"`
	Upstream string `json:"upstream"`
	Key      string `json:"-"`
}

// Sample 的指针字段用 nil 表示未知，保留已观测到的零值。
type Sample struct {
	At             time.Time `json:"at"`
	Version        string    `json:"version"`
	Role           string    `json:"role"`
	Ready          *bool     `json:"ready"`
	Linked         *bool     `json:"linked"`
	Epoch          *int64    `json:"epoch"`
	Offset         *int64    `json:"offset"`
	Bootstraps     *int64    `json:"bootstraps"`
	Upstream       string    `json:"upstream"`
	AOFEnabled     bool      `json:"aof_enabled"`
	Fsync          string    `json:"fsync"`
	RewriteRunning *bool     `json:"rewrite_running"`
	AOFError       *bool     `json:"aof_error"`
	AOFBytes       *int64    `json:"aof_bytes"`
	DumpBytes      *int64    `json:"dump_bytes"`
	HeapBytes      *int64    `json:"heap_bytes"`
	PeakRSSBytes   *int64    `json:"peak_rss_bytes"`
	DiskFreeBytes  *int64    `json:"disk_free_bytes"`
	DiskTotalBytes *int64    `json:"disk_total_bytes"`
	AOFFreeBytes   *int64    `json:"aof_disk_free_bytes"`
	AOFTotalBytes  *int64    `json:"aof_disk_total_bytes"`
	TenantBytes    *int64    `json:"tenant_bytes"`
	QPS            *int64    `json:"qps"`
	Evicted        *int64    `json:"evicted"`
	Load1          *float64  `json:"load1"`
}

// Source 只读取本机，须响应 ctx 取消并返回独立快照。
type Source func(context.Context) (Sample, error)

type Status string

const (
	StatusOK          Status = "ok"
	StatusUnavailable Status = "unavailable"
	StatusTimeout     Status = "timeout"
	StatusStale       Status = "stale"
	StatusInvalid     Status = "invalid"
)

type Node struct {
	Alias        string   `json:"alias"`
	ExpectedRole string   `json:"expected_role"`
	Status       Status   `json:"status"`
	Sample       *Sample  `json:"sample,omitempty"`
	LagBytes     *int64   `json:"lag_bytes,omitempty"`
	Issues       []string `json:"issues"`
}

type Report struct {
	Cluster   string    `json:"cluster"`
	SampledAt time.Time `json:"sampled_at"`
	Expected  int       `json:"expected"`
	Reachable int       `json:"reachable"` // 有合法样本的成员，含明确标记的 stale
	Nodes     []Node    `json:"nodes"`
	LocalOnly bool      `json:"local_only"`
}

// ValidAlias excludes IP addresses from the names shared with clients.
func ValidAlias(s string) bool {
	return aliasPattern.MatchString(s) && net.ParseIP(s) == nil
}

func validOrigin(raw string) bool {
	if len(raw) > maxOrigin {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || raw != "https://"+u.Host || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if p := u.Port(); p != "" {
		port, err := strconv.ParseUint(p, 10, 16)
		if err != nil || port == 0 {
			return false
		}
	}
	return true
}

// Validate 接受空清单以显示无节点状态。非空清单必须是一主、零或多个直属副本。
func Validate(members []Member) error {
	if len(members) > maxMembers {
		return fmt.Errorf("diagnostics: membership exceeds %d nodes", maxMembers)
	}
	aliases, origins := map[string]bool{}, map[string]bool{}
	var primary string
	for i, m := range members {
		if !ValidAlias(m.Alias) || aliases[m.Alias] {
			return fmt.Errorf("diagnostics: member %d has invalid or duplicate alias", i)
		}
		aliases[m.Alias] = true
		if m.URL != "" && !validOrigin(m.URL) {
			return fmt.Errorf("diagnostics: member %d requires an HTTPS origin", i)
		}
		if (m.URL != "" || m.Key != "") && !ValidKeyFormat(m.Key) {
			return fmt.Errorf("diagnostics: member %d has a missing or invalid bearer key", i)
		}
		origin := strings.TrimSuffix(strings.ToLower(m.URL), ":443")
		if origins[origin] {
			return fmt.Errorf("diagnostics: member %d duplicates a source", i)
		}
		origins[origin] = true
		switch m.Role {
		case master:
			if primary != "" || m.Upstream != "" {
				return errors.New("diagnostics: expected one master without upstream")
			}
			primary = m.Alias
		case replica:
		default:
			return fmt.Errorf("diagnostics: member %d has invalid role", i)
		}
	}
	for i, m := range members {
		if m.Role == replica && (primary == "" || m.Upstream != primary) {
			return fmt.Errorf("diagnostics: member %d must reference the configured master", i)
		}
	}
	return nil
}

// normalize 同样约束本机与远端数据，禁止自由文本和未经声明的数值哨兵。
func (s *Sample) normalize() bool {
	s.At = s.At.UTC()
	if s.At.IsZero() || s.At.Year() < 1 || s.At.Year() > 9999 || (s.Version != "" && !versionPattern.MatchString(s.Version)) {
		return false
	}
	if s.Role != master && s.Role != replica || s.Upstream != "" && (s.Role != replica || !ValidAlias(s.Upstream)) {
		return false
	}
	switch s.Fsync {
	case "", "always", "everysec", "no":
	default:
		return false
	}
	for _, p := range []*int64{s.Epoch, s.Offset, s.Bootstraps, s.AOFBytes, s.DumpBytes, s.HeapBytes,
		s.PeakRSSBytes, s.DiskFreeBytes, s.DiskTotalBytes, s.AOFFreeBytes, s.AOFTotalBytes, s.TenantBytes, s.QPS, s.Evicted} {
		if p != nil && *p < 0 {
			return false
		}
	}
	return normalizeDisk(&s.DiskFreeBytes, &s.DiskTotalBytes) && normalizeDisk(&s.AOFFreeBytes, &s.AOFTotalBytes) &&
		(s.Load1 == nil || (*s.Load1 >= 0 && !math.IsInf(*s.Load1, 0)))
}

func normalizeDisk(free, total **int64) bool {
	if *total == nil {
		return true
	}
	if *free != nil && **free > **total {
		return false
	}
	if **total == 0 {
		*free, *total = nil, nil
	}
	return true
}
