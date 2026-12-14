package diagnostics

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const (
	SamplePath     = "/internal/diagnostics/sample"
	maxKeyBytes    = 1024
	maxSampleBytes = 8 << 10
	maxConcurrent  = 4
	nodeTimeout    = 2 * time.Second
)

// ValidKeyFormat checks the Bearer syntax used by both ends of node sampling.
func ValidKeyFormat(key string) bool {
	return len(key) <= maxKeyBytes && keyPattern.MatchString(key)
}

func authorized(header http.Header, want [sha256.Size]byte) bool {
	values := header.Values("Authorization")
	if len(values) != 1 {
		return false
	}
	scheme, key, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !ValidKeyFormat(key) {
		return false
	}
	got := sha256.Sum256([]byte(key))
	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

// Handler 只提供本机单次采样，独立于管理端凭据和聚合逻辑。
func Handler(key string, local Source) http.Handler {
	if !ValidKeyFormat(key) || local == nil {
		return http.NotFoundHandler()
	}
	want := sha256.Sum256([]byte(key))
	slots := make(chan struct{}, maxConcurrent)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		switch {
		case r.URL.EscapedPath() != SamplePath || r.URL.RawQuery != "" || r.URL.ForceQuery:
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method != http.MethodGet:
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		case !authorized(r.Header, want):
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		case r.ContentLength != 0 || len(r.TransferEncoding) != 0:
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), nodeTimeout)
		defer cancel()
		s, err := local(ctx)
		if err != nil || ctx.Err() != nil || !s.normalize() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(s); err != nil {
			slog.Warn("diagnostics_sample", "result", "write_failed")
		}
	})
}

func sampleClient(client *http.Client) *http.Client {
	// 不继承 Cookie，也不允许跳转把采样凭据带到清单以外。
	c := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if client != nil {
		c.Timeout, c.Transport = client.Timeout, client.Transport
	}
	if c.Transport == nil {
		c.Transport = &http.Transport{
			MaxResponseHeaderBytes: 16 << 10, DisableCompression: true,
			MaxIdleConns: maxConcurrent, IdleConnTimeout: 30 * time.Second,
		}
	}
	return c
}

func failure(ctx context.Context, err error) Status {
	var timeout interface{ Timeout() bool }
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &timeout) && timeout.Timeout()) {
		return StatusTimeout
	}
	return StatusUnavailable
}

func (c *Collector) read(ctx context.Context, m Member) (Sample, Status) {
	if m.URL == "" {
		if c.local == nil {
			return Sample{}, StatusUnavailable
		}
		s, err := c.local(ctx)
		if err != nil || ctx.Err() != nil {
			return Sample{}, failure(ctx, err)
		}
		return s, StatusOK
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.URL+SamplePath, nil)
	if err != nil {
		return Sample{}, StatusInvalid
	}
	req.Header.Set("Authorization", "Bearer "+m.Key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.client.Do(req)
	if err != nil {
		return Sample{}, failure(ctx, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return Sample{}, StatusTimeout
	case http.StatusOK:
	default:
		return Sample{}, StatusUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSampleBytes+1))
	if err != nil || ctx.Err() != nil {
		return Sample{}, failure(ctx, err)
	}
	var s Sample
	if len(data) > maxSampleBytes || !decodeSample(data, &s) {
		return Sample{}, StatusInvalid
	}
	return s, StatusOK
}

// encoding/json 默认忽略字段名大小写、覆盖重复键、把 null 解为 bool 零值。
// 样本为扁平对象，先检查键和值，再按结构体白名单与精确数值类型解码。
func decodeSample(data []byte, s *Sample) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return false
	}
	seen := make(map[string]bool)
	for d.More() {
		t, err := d.Token()
		k, ok := t.(string)
		if err != nil || !ok || !fieldPattern.MatchString(k) || seen[k] {
			return false
		}
		seen[k] = true
		v, err := d.Token()
		if _, nested := v.(json.Delim); err != nil || nested || (k == "aof_enabled" && v == nil) {
			return false
		}
	}
	if _, err := d.Token(); err != nil || !seen["aof_enabled"] {
		return false
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return false
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(s) == nil
}
