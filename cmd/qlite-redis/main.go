package main

import (
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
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

	// 给 Go 运行时设软内存上限。
	//
	// 租户配额统计的是「存活堆字节数」，而进程 RSS 通常是它的约 2 倍：
	// Go 默认 GOGC=100 会让堆增长到存活量的两倍才回收，且不会立刻把空闲页
	// 还给操作系统。设了 GOMEMLIMIT 后，运行时会在接近上限时加大回收力度，
	// 把内存压力变成 CPU 开销，而不是等着被 OOM killer 杀掉。
	//
	// 容量规划建议：所有租户配额之和不超过 GOMEMLIMIT 的一半。
	if cfg.GoMemoryLimitBytes > 0 {
		debug.SetMemoryLimit(cfg.GoMemoryLimitBytes)
		logger.Info("Go memory limit applied", "bytes", cfg.GoMemoryLimitBytes)
	}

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
