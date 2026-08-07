package main

import (
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/api"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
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
	redis.ConfigureDiskKVBasePath(cfg.DiskKVPath)

	manager := redis.NewTenantManager()
	defer manager.Close()
	isReplica := cfg.ReplicaOf != ""
	if isReplica {
		redis.ReplicaMode.Store(true)
	}

	// 加载持久化数据（从节点启动即全量重同步，本地快照仅作 promote 后的基线）
	if cfg.AOFEnabled && !isReplica {
		if err := persistence.RecoverAOFRewrite(cfg.AOFPath, cfg.PersistencePath); err != nil {
			logger.Error("failed to recover interrupted AOF rewrite", "error", err)
			os.Exit(1)
		}
	}
	rdb := persistence.NewRDB(cfg.PersistencePath, cfg.PersistenceInterval, manager)
	if !isReplica {
		if err := rdb.Load(); err != nil {
			logger.Error("failed to load RDB", "error", err)
			os.Exit(1)
		}
	}

	var aof *persistence.AOF
	if cfg.AOFEnabled && !isReplica {
		aof = persistence.NewAOF(cfg.AOFPath, cfg.AOFFsync, manager)
		if err := aof.Replay(); err != nil {
			logger.Error("failed to replay AOF", "error", err, "path", cfg.AOFPath)
			os.Exit(1)
		}
		if err := aof.Open(); err != nil {
			logger.Error("failed to open AOF", "error", err, "path", cfg.AOFPath)
			os.Exit(1)
		}
		aof.EnableAutoRewrite(cfg.AOFAutoRewriteBytes, rdb)
		aof.ConfigureRewritePacing(cfg.AOFRewriteReplayBatch, time.Duration(cfg.AOFRewriteReplayPauseMS)*time.Millisecond)
		logger.Info("AOF enabled", "path", cfg.AOFPath, "fsync", cfg.AOFFsync)
	}
	// AOF 开启时，RDB 必须只由 Rewrite 在同一提交事务里更新。独立的周期
	// Dump 会生成“较新 RDB + 仍含完整历史的 AOF”，重启后对 INCR/RPUSH/XADD
	// 等非幂等命令双重回放。未开启 AOF 时仍沿用周期快照。
	if aof == nil {
		rdb.Start()
	}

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

	// 从节点：启动复制循环并注入 promote 回调
	var replica *repl.Replica
	if isReplica {
		replica = repl.Start(cfg.ReplicaOf, cfg.MasterToken, manager, rdb, cfg.PersistencePath)
		apiSrv.SetReplicaStatus(func() any { return replica.Snapshot() })
		apiSrv.SetPromote(func() error {
			replica.Stop()
			redis.ReplicaMode.Store(false)
			// 固化当前状态为本地基线，promote 后按普通主节点持续快照
			return rdb.Dump()
		})
		logger.Info("running as replica", "master", cfg.ReplicaOf)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutting down...")
	if replica != nil {
		replica.Stop()
	}
	redisSrv.Stop()
	apiSrv.Stop()
	if aof != nil {
		if err := aof.Close(); err != nil {
			logger.Error("failed to close AOF", "error", err)
		}
	} else {
		rdb.Stop() // 无 AOF 时，停机前固化最后一份快照
	}
	manager.Close() // 停止后台过期回收
}
