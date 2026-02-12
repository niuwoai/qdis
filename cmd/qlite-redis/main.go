package main

import (
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"qlite-redis/config"
	"qlite-redis/internal/api"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func main() {
	cfg := config.Load()
	logger.Init()

	manager := redis.NewTenantManager()

	// 加载持久化数据
	rdb := persistence.NewRDB(cfg.PersistencePath, cfg.PersistenceInterval, manager)
	if err := rdb.Load(); err != nil {
		logger.Error("failed to load RDB", "error", err)
		os.Exit(1)
	}
	rdb.Start()

	// Redis 协议服务器
	redisSrv := redis.NewServer(cfg.RedisListenAddr, manager)
	go func() {
		if err := redisSrv.Start(); err != nil {
			logger.Error("Redis server error", "error", err)
		}
	}()

	// REST API 服务器
	apiSrv := api.NewServer(cfg.ControlListenAddr, cfg.ControlToken, manager, cfg.RedisListenAddr, cfg.PersistencePath)
	go func() {
		if err := apiSrv.Start(); err != nil && err != http.ErrServerClosed {
			logger.Error("API server error", "error", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutting down...")
	redisSrv.Stop()
	apiSrv.Stop()
	rdb.Stop() // 显式调用，不依赖 defer；确保快照在进程退出前保存
}
