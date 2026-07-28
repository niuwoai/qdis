package config

import (
	"os"
	"strconv"
)

// Version 当前版本号
var Version = "1.6.0-rc1"

// Config 配置
type Config struct {
	RedisListenAddr     string
	ControlListenAddr   string
	ControlToken        string
	PersistencePath     string
	PersistenceInterval int // 分钟
	AOFEnabled          bool
	AOFPath             string
	AOFFsync            string

	// GoMemoryLimitBytes 是交给 Go 运行时的软内存上限（GOMEMLIMIT）；
	// 0 表示不设置，沿用 Go 的默认行为
	GoMemoryLimitBytes int64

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
		PersistencePath:     getEnv("PERSISTENCE_PATH", "./dump.rdb"),
		PersistenceInterval: getEnvInt("PERSISTENCE_INTERVAL", 5),
		AOFEnabled:          getEnvBool("AOF_ENABLED", false),
		AOFPath:             getEnv("AOF_PATH", "./appendonly.aof"),
		AOFFsync:            getEnv("AOF_FSYNC", "everysec"),

		GoMemoryLimitBytes: getEnvInt64("GO_MEMORY_LIMIT_BYTES", 0),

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
