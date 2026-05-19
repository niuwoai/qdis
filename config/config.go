package config

import (
	"os"
	"strconv"
)

// Version 当前版本号
var Version = "1.1.2-rc6"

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
