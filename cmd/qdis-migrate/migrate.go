package main

import (
	"crypto/sha256"
	"errors"
	"math"
	"sort"
	"strconv"
	"time"
)

const (
	pageSize  = "128"
	maxExpiry = math.MaxInt64 / int64(time.Millisecond)
)

// 清单只在内存中保留键、绝对过期时刻和摘要。重跑从头读取、比对目标，不信任外部断点。
type signature struct {
	expiry int64
	digest [sha256.Size]byte
}

type source struct {
	call     command
	kind     string
	fieldTTL bool
}

type snapshot struct {
	typ    string
	expiry int64
	dump   string
	checks
}

func (s snapshot) signature() signature {
	return signature{expiry: s.expiry, digest: sha256.Sum256([]byte(s.dump))}
}

func (src source) read(key string) (snapshot, error) {
	var s snapshot
	s.checkBytes([]byte(key))
	v, err := src.call("TYPE", key)
	if err != nil {
		return s, err
	}
	if v.kind != '+' {
		return s, badReply
	}
	switch v.text {
	case "string", "list", "set", "hash", "zset", "stream":
		s.typ = v.text
	case "none":
		return s, issue("source_changed")
	default:
		s.typ = "unsupported"
		return s, issue("unsupported_type")
	}
	s.expiry, err = src.call.integer("PEXPIRETIME", key)
	if err != nil {
		return s, err
	}
	if s.expiry != -1 && (s.expiry <= time.Now().UnixMilli() || s.expiry > maxExpiry) {
		return s, issue("expired_or_unrepresentable_ttl")
	}
	var p payload
	if src.kind == "qdis" {
		p, s.dump, err = native(src.call, key, s.typ)
	} else {
		p, err = redisValue(src.call, key, s.typ, src.fieldTTL, &s.checks)
	}
	if err != nil {
		return s, err
	}
	if err := s.inspect(p, src.kind); err != nil {
		return s, err
	}
	if src.kind != "qdis" {
		s.dump, err = p.encode()
	}
	return s, err
}

func (src source) keys() ([]string, error) {
	count, err := src.call.integer("DBSIZE")
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	cursors := make(map[string]bool)
	var keys []string
	for cursor := "0"; ; {
		if cursors[cursor] {
			return nil, issue("cursor_cycle")
		}
		cursors[cursor] = true
		v, err := src.call("SCAN", cursor, "COUNT", pageSize)
		if err != nil {
			return nil, err
		}
		if v.kind != '*' || len(v.list) != 2 || v.list[0].kind != '$' || v.list[1].kind != '*' {
			return nil, badReply
		}
		cursor = v.list[0].text
		if _, err := strconv.ParseUint(cursor, 10, 64); err != nil {
			return nil, badReply
		}
		for _, key := range v.list[1].list {
			if key.kind != '$' {
				return nil, badReply
			}
			if !seen[key.text] {
				keys = append(keys, key.text)
				seen[key.text] = true
			}
		}
		if cursor == "0" {
			break
		}
	}
	if int64(len(keys)) != count {
		return nil, issue("scan_count_mismatch")
	}
	sort.Strings(keys)
	return keys, nil
}

// matched=false 且无错误表示目标不存在。目标内容或 TTL 不同一律拒绝。
func compare(dst command, key string, expected signature) (bool, error) {
	v, err := dst("DUMP", key)
	if err != nil {
		return false, err
	}
	if v.kind == 0 {
		return false, nil
	}
	if v.kind != '$' {
		return false, badReply
	}
	if sha256.Sum256([]byte(v.text)) != expected.digest {
		return false, issue("target_value_conflict")
	}
	expiry, err := dst.integer("PEXPIRETIME", key)
	if err != nil {
		return false, err
	}
	if expiry != expected.expiry {
		return false, issue("target_ttl_conflict")
	}
	return true, nil
}

// 只继续扫描明确可跳过的单键阻断项；传输或协议错误后不能再复用连接。
func blocker(err error) bool {
	var e issue
	if !errors.As(err, &e) {
		return false
	}
	switch e {
	case "unsupported_type", "redis_hll_or_magic_collision", "unconfirmed_hll_format", "redis_stream_groups",
		"hash_field_ttl", "expired_or_unrepresentable_ttl", "target_value_conflict", "target_ttl_conflict":
		return true
	}
	return false
}

func migrate(src source, dst command, r *report) error {
	keys, err := src.keys()
	if err != nil {
		return err
	}
	r.Scanned = len(keys)
	plan := make([]signature, len(keys))
	for i, key := range keys {
		s, err := src.read(key)
		r.observe(s)
		if err == nil {
			plan[i] = s.signature()
			if dst == nil {
				continue
			}
			var matched bool
			matched, err = compare(dst, key, plan[i])
			if err == nil {
				if matched {
					r.Matched++
				} else {
					r.Missing++
				}
				continue
			}
		}
		if !blocker(err) {
			return err
		}
		r.Issues[code(err)]++
	}
	if r.Mode == "verify" && r.Missing > 0 {
		r.Issues["target_missing"] = r.Missing
	}
	if len(r.Issues) != 0 {
		r.Status = "blocked"
		return nil
	}
	if err := src.checkCount(len(keys)); err != nil {
		return err
	}
	switch r.Mode {
	case "check":
		r.Status = "ready"
		return nil
	case "verify":
		r.Verified = r.Matched
	case "apply":
		if err := apply(src, dst, keys, plan, r); err != nil {
			return err
		}
	default:
		return issue("invalid_mode")
	}
	r.Status = "verified"
	return nil
}

func (src source) checkCount(expected int) error {
	n, err := src.call.integer("DBSIZE")
	if err != nil {
		return err
	}
	if n != int64(expected) {
		return issue("source_changed")
	}
	return nil
}

func apply(src source, dst command, keys []string, plan []signature, r *report) error {
	for i, key := range keys {
		s, err := src.read(key)
		if err != nil {
			return err
		}
		if s.signature() != plan[i] {
			return issue("source_changed")
		}
		matched, err := compare(dst, key, plan[i])
		if err != nil {
			return err
		}
		if !matched {
			ttl := "0"
			if s.expiry > 0 {
				if s.expiry <= time.Now().UnixMilli() {
					return issue("source_changed")
				}
				ttl = strconv.FormatInt(s.expiry, 10)
			}
			// 不使用 REPLACE；即使检查后有竞争写入，RESTORE 也会返回 BUSYKEY。
			if err := dst.expectOK("RESTORE", key, ttl, s.dump, "ABSTTL"); err != nil {
				return err
			}
			r.Written++
			ok, err := compare(dst, key, plan[i])
			if err != nil {
				return err
			}
			if !ok {
				return issue("target_missing_after_restore")
			}
		}
		r.Verified++
	}
	return src.checkCount(len(keys))
}
