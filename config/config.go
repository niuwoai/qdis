package config

import (
	"os"
	"strconv"
)

// Version 当前版本号
var Version = "1.18.0-rc1"

// Config 配置
type Config struct {
	RedisListenAddr     string
	ControlListenAddr   string
	ControlToken        string
	DiagnosticsJSON     string
	DiagnosticNodeKey   string
	DiagnosticUpstream  string
	OIDCClientSecret    string
	PersistencePath     string
	PersistenceInterval int // 分钟
	AOFEnabled          bool
	AOFPath             string
	AOFFsync            string

	// GoMemoryLimitBytes 是交给 Go 运行时的软内存上限（GOMEMLIMIT）；
	// 0 表示不设置，沿用 Go 的默认行为
	GoMemoryLimitBytes int64
	DiskKVPath         string

	// AOFAutoRewriteBytes 是 AOF 自动 rewrite 的触发阈值（字节）；
	// 0 表示不自动 rewrite。同时要求相对上次基线至少翻倍才会真的触发。
	AOFAutoRewriteBytes int64
	// AOFRewriteReplayBatch/AOFRewriteReplayPauseMS 控制离线折叠每处理多少条
	// AOF 记录主动让出一小段时间；任一为 0 时关闭主动节流。
	AOFRewriteReplayBatch   int
	AOFRewriteReplayPauseMS int

	// ReplicaOf 非空即以从节点启动，值为主节点控制 API 基地址
	// （如 http://10.0.0.1:16380）。从节点只读，经复制流跟随主节点。
	ReplicaOf   string
	MasterToken string // 访问主节点控制 API 的 token，缺省复用 CONTROL_TOKEN

	// 安全阈值，均按来源 IP 统计；0 表示使用内置默认值
	MaxConnPerIP       int
	UnauthCmdPerSec    int
	AuthMaxFailures    int
	AuthLockoutSeconds int
}

// Load 加载配置
func Load() *Config {
	return &Config{
		RedisListenAddr:     getEnv("REDIS_LISTEN_ADDR", ":16379"),
		ControlListenAddr:   getEnv("CONTROL_LISTEN_ADDR", "127.0.0.1:16380"),
		ControlToken:        getEnv("CONTROL_TOKEN", ""),
		DiagnosticsJSON:     os.Getenv("QDIS_DIAGNOSTICS"),
		DiagnosticNodeKey:   os.Getenv("QDIS_SAMPLE_KEY"),
		DiagnosticUpstream:  os.Getenv("QDIS_SAMPLE_UPSTREAM"),
		OIDCClientSecret:    os.Getenv("QDIS_OIDC_CLIENT_SECRET"),
		PersistencePath:     getEnv("PERSISTENCE_PATH", "./dump.rdb"),
		PersistenceInterval: getEnvInt("PERSISTENCE_INTERVAL", 5),
		AOFEnabled:          getEnvBool("AOF_ENABLED", false),
		AOFPath:             getEnv("AOF_PATH", "./appendonly.aof"),
		AOFFsync:            getEnv("AOF_FSYNC", "everysec"),

		GoMemoryLimitBytes: getEnvInt64("GO_MEMORY_LIMIT_BYTES", 0),
		DiskKVPath:         getEnv("DISK_KV_PATH", "./data/disk-kv"),

		AOFAutoRewriteBytes:     getEnvInt64("AOF_AUTO_REWRITE_BYTES", 256*1024*1024),
		AOFRewriteReplayBatch:   getEnvInt("AOF_REWRITE_REPLAY_BATCH", 500_000),
		AOFRewriteReplayPauseMS: getEnvInt("AOF_REWRITE_REPLAY_PAUSE_MS", 5),

		ReplicaOf:   getEnv("REPLICA_OF", ""),
		MasterToken: getEnv("MASTER_TOKEN", getEnv("CONTROL_TOKEN", "")),

		MaxConnPerIP:       getEnvInt("MAX_CONN_PER_IP", 0),
		UnauthCmdPerSec:    getEnvInt("UNAUTH_CMD_PER_SEC", 0),
		AuthMaxFailures:    getEnvInt("AUTH_MAX_FAILURES", 0),
		AuthLockoutSeconds: getEnvInt("AUTH_LOCKOUT_SECONDS", 0),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvInt64(key string, defaultValue int64) int64 {
	if value := os.Getenv(key); value != "" {
		if parsed, err := strconv.ParseInt(value, 10, 64); err == nil {
			return parsed
		}
	}
	return defaultValue
}
