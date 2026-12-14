package redis

import (
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"

	"qlite-redis/config"
)

// serverStartedAt 供 INFO 的 uptime 使用。
var serverStartedAt = time.Now()

// infoSection 是 INFO 的一个分节。
type infoSection struct {
	name   string
	fields func(s *Server, tenant *TenantStore, b *strings.Builder)
}

// INFO 的分节名与字段名沿用 Redis 的约定，现成的监控采集器可以直接解析。
//
// 关键取舍：**所有指标都是当前租户视角，不是进程视角**。多租户下把全进程的
// keyspace 大小、内存占用暴露给单个租户既无意义也是信息泄露；进程级指标
// 走控制 API（/api/v1/status），那里有 token 鉴权。
var infoSections = []infoSection{
	{"Server", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		// redis_version 报一个 7.x：客户端库常按它决定启用哪些特性，
		// 报 0.x 会让部分库直接降级到最保守的行为
		writeInfoField(b, "redis_version", "7.0.0")
		writeInfoField(b, "qlite_version", config.Version)
		writeInfoField(b, "mode", "standalone")
		writeInfoField(b, "os", runtime.GOOS)
		writeInfoField(b, "go_version", runtime.Version())
		writeInfoField(b, "uptime_in_seconds", strconv.FormatInt(int64(time.Since(serverStartedAt).Seconds()), 10))
		writeInfoField(b, "uptime_in_days", strconv.FormatInt(int64(time.Since(serverStartedAt).Hours()/24), 10))
	}},
	{"Clients", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		writeInfoField(b, "connected_clients", strconv.Itoa(tenant.ConnectedClients()))
		writeInfoField(b, "blocked_clients", strconv.Itoa(tenant.blocking.waiterCount()))
	}},
	{"Memory", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		cfg := tenant.Config()
		used, limit := tenant.GetUsedBytes(), cfg.Memory
		writeInfoField(b, "used_memory", strconv.FormatInt(used, 10))
		writeInfoField(b, "used_memory_human", humanBytes(used))
		writeInfoField(b, "maxmemory", strconv.FormatInt(limit, 10))
		writeInfoField(b, "maxmemory_human", humanBytes(limit))
		writeInfoField(b, "maxmemory_policy", cfg.Policy.String())
		if limit > 0 {
			// 配额使用率：容量告警直接用这一项，不必自己算
			writeInfoField(b, "used_memory_ratio",
				strconv.FormatFloat(float64(used)/float64(limit), 'f', 4, 64))
		}
	}},
	{"Persistence", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		writeInfoField(b, "aof_enabled", boolField(s.aof.Load() != nil))
	}},
	{"Stats", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		cfg := tenant.Config()
		st := tenant.RequestStats()
		writeInfoField(b, "instantaneous_ops_per_sec", strconv.Itoa(tenant.RequestQPS()))
		writeInfoField(b, "requests_received", strconv.FormatUint(st.Received, 10))
		writeInfoField(b, "requests_succeeded", strconv.FormatUint(st.Succeeded, 10))
		writeInfoField(b, "requests_failed", strconv.FormatUint(st.Failed, 10))
		writeInfoField(b, "requests_rate_limited", strconv.FormatUint(st.Limited, 10))

		// 过期与淘汰分开统计：前者是业务预期内的，后者是配额不足的信号，
		// 混在一起会掩盖真正需要扩容的情况
		writeInfoField(b, "expired_keys", strconv.FormatInt(tenant.ExpiredKeys(), 10))
		writeInfoField(b, "evicted_keys", strconv.FormatInt(tenant.EvictedKeys(), 10))
		writeInfoField(b, "qps_limit", strconv.Itoa(cfg.QPS))
		writeInfoField(b, "tps_limit", strconv.Itoa(cfg.TPS))
	}},
	{"Replication", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		writeInfoField(b, "role", roleName())
	}},
	{"Keyspace", func(s *Server, tenant *TenantStore, b *strings.Builder) {
		// 只列出非空的逻辑库，与 Redis 一致
		tenant.mu.RLock()
		defer tenant.mu.RUnlock()
		for i := 0; i < NumDBs; i++ {
			db := tenant.dbs[i]
			if len(db.entries) == 0 {
				continue
			}
			writeInfoField(b, "db"+strconv.Itoa(i),
				"keys="+strconv.Itoa(len(db.entries))+
					",expires="+strconv.Itoa(len(db.ttlKeys))+
					",avg_ttl=0")
		}
	}},
}

func writeInfoField(b *strings.Builder, name, value string) {
	b.WriteString(name)
	b.WriteByte(':')
	b.WriteString(value)
	b.WriteString("\r\n")
}

func boolField(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

func roleName() string {
	if ReplicaMode.Load() {
		return "slave"
	}
	return "master"
}

// humanBytes 输出 Redis 风格的可读容量（如 1.50M）。
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + "B"
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit && exp < 3; v /= unit {
		div *= unit
		exp++
	}
	return strconv.FormatFloat(float64(n)/float64(div), 'f', 2, 64) + string("KMGT"[exp])
}

// cmdInfo 处理 INFO [section]
func (s *Server) cmdInfo(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) > 1 {
		conn.WriteError(errWrongArgs("INFO"))
		return
	}
	want := ""
	if len(args) == 1 {
		want = strings.ToLower(args[0])
	}
	all := want == "" || want == "all" || want == "default" || want == "everything"

	var b strings.Builder
	for _, sec := range infoSections {
		if !all && want != strings.ToLower(sec.name) {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString("# ")
		b.WriteString(sec.name)
		b.WriteString("\r\n")
		sec.fields(s, tenant, &b)
	}
	conn.WriteBulkString(b.String())
}

// cmdDBSize 处理 DBSIZE 命令（返回当前 db 的 key 数量）
func (s *Server) cmdDBSize(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 0 {
		conn.WriteError(errWrongArgs("DBSIZE"))
		return
	}

	conn.WriteInt(db.GetKeyCount())
}

// cmdTime 处理 TIME：返回 [unix 秒, 微秒] 两个字符串。
//
// 它是脚本里非确定性的典型来源——正因为复制传播的是副作用而不是脚本本身，
// 脚本里用 TIME 决定写什么才不会导致主从分叉。
func (s *Server) cmdTime(conn redcon.Conn, args []string) {
	if len(args) != 0 {
		conn.WriteError(errWrongArgs("TIME"))
		return
	}
	now := time.Now()
	conn.WriteArray(2)
	conn.WriteBulkString(strconv.FormatInt(now.Unix(), 10))
	conn.WriteBulkString(strconv.FormatInt(int64(now.Nanosecond()/1000), 10))
}
