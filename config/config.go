package config

import (
	"os"
	"strconv"
)

// Version 当前版本号
var Version = "1.1.2-rc3"

// Config 配置
type Config struct {
	RedisListenAddr    string
	ControlListenAddr  string
	ControlToken       string
	PersistencePath    string
	PersistenceInterval int // 分钟
}

// Load 加载配置
func Load() *Config {
	return &Config{
		RedisListenAddr:    getEnv("REDIS_LISTEN_ADDR", ":16379"),
		ControlListenAddr:  getEnv("CONTROL_LISTEN_ADDR", "127.0.0.1:16380"),
		ControlToken:       getEnv("CONTROL_TOKEN", ""),
		PersistencePath:    getEnv("PERSISTENCE_PATH", "./dump.rdb"),
		PersistenceInterval: getEnvInt("PERSISTENCE_INTERVAL", 5),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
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
