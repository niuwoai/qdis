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

	redis.ConfigureSecurity(redis.SecurityLimits{
		MaxConnPerIP:       cfg.MaxConnPerIP,
		UnauthCmdPerSec:    cfg.UnauthCmdPerSec,
		AuthMaxFailures:    cfg.AuthMaxFailures,
		AuthLockoutSeconds: cfg.AuthLockoutSeconds,
	})

	manager := redis.NewTenantManager()

	// 加载持久化数据
	rdb := persistence.NewRDB(cfg.PersistencePath, cfg.PersistenceInterval, manager)
	if err := rdb.Load(); err != nil {
		logger.Error("failed to load RDB", "error", err)
		os.Exit(1)
	}

	var aof *persistence.AOF
	if cfg.AOFEnabled {
		aof = persistence.NewAOF(cfg.AOFPath, cfg.AOFFsync, manager)
		if err := aof.Replay(); err != nil {
			logger.Error("failed to replay AOF", "error", err, "path", cfg.AOFPath)
			os.Exit(1)
		}
		if err := aof.Open(); err != nil {
			logger.Error("failed to open AOF", "error", err, "path", cfg.AOFPath)
			os.Exit(1)
		}
		defer aof.Close()
		logger.Info("AOF enabled", "path", cfg.AOFPath, "fsync", cfg.AOFFsync)
	}
	rdb.Start()

	// Redis 协议服务器
	redisSrv := redis.NewServer(cfg.RedisListenAddr, manager)
	if aof != nil {
		redisSrv.SetAOF(aof)
	}
	go func() {
		if err := redisSrv.Start(); err != nil {
			logger.Error("Redis server error", "error", err)
		}
	}()

	// REST API 服务器
	apiSrv := api.NewServer(cfg.ControlListenAddr, cfg.ControlToken, manager, cfg.RedisListenAddr, cfg.PersistencePath)
	apiSrv.SetRDB(rdb)
	if aof != nil {
		apiSrv.SetAOF(aof)
	}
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
	rdb.Stop()      // 显式调用，不依赖 defer；确保快照在进程退出前保存
	manager.Close() // 停止后台过期回收
}
