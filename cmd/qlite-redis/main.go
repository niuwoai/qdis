package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/adminplane"
	"qlite-redis/internal/api"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

func main() {
	cfg := config.Load()
	logger.Init()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		logger.Error("server stopped with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *config.Config) error {
	// 先占用两个端口。任一端口不可用都不启动恢复、复制或对外服务。
	redisListener, err := net.Listen("tcp", cfg.RedisListenAddr)
	if err != nil {
		return fmt.Errorf("bind Redis listener: %w", err)
	}
	defer redisListener.Close()
	controlListener, err := net.Listen("tcp", cfg.ControlListenAddr)
	if err != nil {
		return fmt.Errorf("bind control listener: %w", err)
	}
	defer controlListener.Close()

	// Go 默认 GOGC=100 会让堆增长到存活量的两倍才回收。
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
	var replica *repl.Replica
	defer func() {
		manager.Close()
		if replica != nil {
			replica.ReleaseStorage()
		}
	}()
	rdb := persistence.NewRDB(cfg.PersistencePath, cfg.PersistenceInterval, manager)
	redisSrv := redis.NewServer(cfg.RedisListenAddr, manager)
	apiSrv := api.NewServer(cfg.ControlListenAddr, cfg.ControlToken, manager, redisListener.Addr().String(), cfg.PersistencePath)
	apiSrv.SetRDB(rdb)
	apiSrv.SetStatusAOFPath(cfg.AOFPath)
	redis.ReplicaMode.Store(cfg.ReplicaOf != "")
	if cfg.ReplicaOf != "" {
		// 从库启动不加载、覆盖本地旧文件对，也不运行周期快照。
		replica = repl.Start(cfg.ReplicaOf, cfg.MasterToken, manager, rdb, cfg.PersistencePath)
		apiSrv.SetReplicaStatus(replica.Snapshot)
		apiSrv.SetPromote(func() error {
			if err := replica.StopForPromotion(); err != nil {
				return err
			}
			return promote(cfg, manager, rdb, redisSrv, apiSrv)
		})
	} else {
		aof, err := restore(cfg, manager, rdb)
		if err != nil {
			return err
		}
		if aof != nil {
			redisSrv.SetAOF(aof)
			apiSrv.SetAOF(aof)
		} else {
			// 开启 AOF 时只有重写能更新快照，否则重启会把同一段历史应用两次。
			rdb.Start()
		}
	}
	redis.SetRoleStatus(func(isReplica bool) redis.RoleStatus {
		if isReplica && replica != nil {
			return replicaRole(replica.Snapshot())
		}
		var status redis.RoleStatus
		if aof := apiSrv.AOF(); aof != nil {
			_, status.Offset = aof.Position()
		}
		return status
	})
	defer redis.SetRoleStatus(nil)

	// 先完成所有身份配置和依赖注入，再接收请求。未启用诊断时不发现身份源。
	diagCtx, diagCancel := context.WithTimeout(ctx, 10*time.Second)
	plane, err := adminplane.New(diagCtx, cfg, adminplane.Local{
		Manager: manager, Log: apiSrv.AOF, Replica: replica, DumpPath: cfg.PersistencePath, AOFPath: cfg.AOFPath, Upstream: cfg.DiagnosticUpstream,
	})
	diagCancel()
	if err != nil {
		return fmt.Errorf("initialize diagnostics: %w", err)
	}
	if plane != nil {
		apiSrv.SetDiagnostics(plane.Mount)
	}

	// 所有回调与依赖就绪后才开始处理请求。任一服务意外退出都关闭整个实例。
	exited := make(chan error, 2)
	serve := func(name string, fn func(net.Listener) error, ln net.Listener) {
		err := fn(ln)
		if err == nil {
			err = errors.New("listener closed unexpectedly")
		}
		exited <- fmt.Errorf("%s server: %w", name, err)
	}
	go serve("Redis", redisSrv.Serve, redisListener)
	go serve("control", apiSrv.Serve, controlListener)
	remaining := 2
	select {
	case err = <-exited:
		remaining--
	case <-ctx.Done():
	}
	logger.Info("shutting down")
	// 等控制面升主请求结束后再读取最终的 AOF 指针和角色。
	err = errors.Join(err, apiSrv.Stop())
	if plane != nil {
		plane.Close()
	}
	if replica != nil {
		replica.Stop()
	}
	if closeErr := redisListener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		err = errors.Join(err, closeErr)
	}
	err = errors.Join(err, redisSrv.Stop())
	for range remaining {
		<-exited
	}
	if aof := apiSrv.AOF(); aof != nil {
		if closeErr := aof.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close AOF: %w", closeErr))
		}
	} else if !redis.ReplicaMode.Load() {
		err = errors.Join(err, rdb.Stop())
	}
	return err
}

func restore(cfg *config.Config, manager *redis.TenantManager, rdb *persistence.RDB) (*persistence.AOF, error) {
	if !cfg.AOFEnabled {
		if err := rdb.Load(); err != nil {
			return nil, fmt.Errorf("load RDB: %w", err)
		}
		return nil, manager.StorageError()
	}
	if err := persistence.RecoverAOFRewrite(cfg.AOFPath, cfg.PersistencePath); err != nil {
		return nil, fmt.Errorf("recover interrupted AOF rewrite: %w", err)
	}
	resume := manager.PauseExpiration()
	defer resume()
	if err := rdb.LoadForAOF(cfg.AOFPath); err != nil {
		return nil, fmt.Errorf("load AOF baseline: %w", err)
	}
	aof := persistence.NewAOF(cfg.AOFPath, cfg.AOFFsync, manager)
	if err := aof.Replay(); err != nil {
		return nil, fmt.Errorf("replay AOF: %w", err)
	}
	if err := manager.FinishRecovery(); err != nil {
		return nil, fmt.Errorf("restore storage: %w", err)
	}
	if err := openAOF(cfg, aof, rdb); err != nil {
		return nil, err
	}
	return aof, nil
}

func openAOF(cfg *config.Config, aof *persistence.AOF, rdb *persistence.RDB) error {
	if err := aof.Open(); err != nil {
		return fmt.Errorf("open AOF: %w", err)
	}
	aof.ConfigureRewritePacing(cfg.AOFRewriteReplayBatch, time.Duration(cfg.AOFRewriteReplayPauseMS)*time.Millisecond)
	aof.EnableAutoRewrite(cfg.AOFAutoRewriteBytes, rdb)
	if err := aof.HealthError(); err != nil {
		return errors.Join(fmt.Errorf("check AOF: %w", err), aof.Close())
	}
	return nil
}

// promote 由控制面串行调用。保持只读直到基线和配置的日志都已就绪，失败可重试。
func promote(cfg *config.Config, manager *redis.TenantManager, rdb *persistence.RDB, redisSrv *redis.Server, apiSrv *api.Server) error {
	if err := manager.FinishRecovery(); err != nil {
		return fmt.Errorf("check replica storage: %w", err)
	}
	if cfg.AOFEnabled {
		if err := rdb.PreparePromotion(cfg.AOFPath); err != nil {
			return fmt.Errorf("prepare promotion baseline: %w", err)
		}
		aof := persistence.NewAOF(cfg.AOFPath, cfg.AOFFsync, manager)
		if err := openAOF(cfg, aof, rdb); err != nil {
			return err
		}
		if err := manager.StorageError(); err != nil {
			return errors.Join(fmt.Errorf("check promoted storage: %w", err), aof.Close())
		}
		redisSrv.ActivateAOF(aof)
		apiSrv.SetAOF(aof)
	} else {
		if err := rdb.Dump(); err != nil {
			return fmt.Errorf("persist promotion snapshot: %w", err)
		}
		if err := manager.StorageError(); err != nil {
			return fmt.Errorf("check promoted storage: %w", err)
		}
		rdb.Start()
	}
	redis.ReplicaMode.Store(false)
	return nil
}

func replicaRole(st repl.Status) redis.RoleStatus {
	result := redis.RoleStatus{State: "connect", Offset: st.Offset, Port: st.MasterPort}
	if u, err := url.Parse(st.MasterURL); err == nil {
		result.Host = u.Hostname()
	}
	if st.Linked {
		result.State = "sync"
		if st.Synchronized {
			result.State = "connected"
		}
	}
	return result
}
