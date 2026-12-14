package api

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

// AOF 是复制日志。每个来源、世代对应一份固定 RDB 和从字节 0 开始的尾部。
// 重写可以更换文件对，已有文件描述符仍指向打开时的那一代。
func (s *Server) replicationLog(w http.ResponseWriter) *persistence.AOF {
	aof := s.AOF()
	if redis.ReplicaMode.Load() || aof == nil || s.rdb == nil ||
		aof.HealthError() != nil || s.manager.StorageError() != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replication requires a healthy master with AOF and RDB")
		return nil
	}
	return aof
}

func (s *Server) handleReplicationBootstrap(w http.ResponseWriter, r *http.Request) {
	aof := s.replicationLog(w)
	if aof == nil {
		return
	}
	// 仅全新主库没有基线。串行检查和创建，避免并发加入的从库各自触发重写。
	s.bootstrapMu.Lock()
	defer s.bootstrapMu.Unlock()
	if r.Context().Err() != nil {
		return
	}
	aof.RLock()
	info, err := os.Stat(s.rdb.Path())
	epoch, _ := aof.Position()
	aof.RUnlock()
	if os.IsNotExist(err) {
		if err := aof.Rewrite(s.rdb); err != nil {
			if errors.Is(err, persistence.ErrRewriteInProgress) {
				writeJSONError(w, http.StatusConflict, "initial snapshot is being prepared")
				return
			}
			logger.Error("replication snapshot failed", "error", err)
			writeJSONError(w, http.StatusInternalServerError, "replication snapshot failed")
			return
		}
		epoch, _ = aof.Position()
	} else if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		writeJSONError(w, http.StatusServiceUnavailable, "replication snapshot unavailable")
		return
	}
	if aof.HealthError() != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replication log unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, port, _ := net.SplitHostPort(s.redisPort)
	redisPort, _ := strconv.Atoi(port)
	json.NewEncoder(w).Encode(map[string]any{"source_id": s.sourceID, "epoch": epoch, "offset": int64(0), "redis_port": redisPort, "bound_snapshot": true})
}

// openReplicationFile 在重写提交使用的顺序屏障内校验并打开文件。锁外再传输，
// 慢连接不会阻塞重写。复制导出绝不使用普通备份下载接口的 .bak 回退。
func (s *Server) openReplicationFile(w http.ResponseWriter, r *http.Request, aof *persistence.AOF, snapshot bool) (*os.File, int64, int64) {
	epoch, err := strconv.ParseInt(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil || epoch < 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid replication epoch")
		return nil, 0, 0
	}
	var offset int64
	path := s.rdb.Path()
	if !snapshot {
		path = aof.Path()
		offset, err = strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
		if err != nil || offset < 0 {
			writeJSONError(w, http.StatusBadRequest, "invalid replication offset")
			return nil, 0, 0
		}
	}
	source := r.Header.Get(repl.SourceHeader)
	aof.RLock()
	current, end := aof.Position()
	if (source != "" && source != s.sourceID) || epoch != current || offset > end {
		aof.RUnlock()
		writeJSONError(w, http.StatusConflict, "stale replication position, full resync required")
		return nil, 0, 0
	}
	f, err := os.Open(path)
	aof.RUnlock()
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cannot open replication file")
		return nil, 0, 0
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || (snapshot && info.Size() == 0) ||
		(!snapshot && info.Size() < end) || aof.HealthError() != nil {
		f.Close()
		writeJSONError(w, http.StatusServiceUnavailable, "replication file unavailable")
		return nil, 0, 0
	}
	if offset > 0 {
		var prev [1]byte
		if _, err := f.ReadAt(prev[:], offset-1); err != nil || prev[0] != '\n' {
			f.Close()
			writeJSONError(w, http.StatusConflict, "replication offset is not a record boundary")
			return nil, 0, 0
		}
	}
	w.Header().Set(repl.SourceHeader, s.sourceID)
	w.Header().Set(repl.EpochHeader, strconv.FormatInt(epoch, 10))
	w.Header().Set(repl.EndHeader, strconv.FormatInt(end, 10))
	return f, epoch, offset
}

func (s *Server) handleReplicationExport(w http.ResponseWriter, r *http.Request) {
	aof := s.replicationLog(w)
	if aof == nil {
		return
	}
	f, _, _ := s.openReplicationFile(w, r, aof, true)
	if f == nil {
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, safeExportName(f.Name()), time.Time{}, f)
}

func (s *Server) handleReplicationStream(w http.ResponseWriter, r *http.Request) {
	aof := s.replicationLog(w)
	if aof == nil {
		return
	}
	f, epoch, offset := s.openReplicationFile(w, r, aof, false)
	if f == nil {
		return
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cannot seek replication log")
		return
	}
	controller := http.NewResponseController(w)
	if err := clearWriteDeadline(w); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "cannot stream replication log")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Add("Trailer", repl.ResyncTrailer)
	if err := controller.Flush(); err != nil {
		return
	}
	logger.Info("replica attached", "epoch", epoch, "offset", offset)
	// 只发送 AOF 已发布的字节区间。按块复制，不按记录长度分配缓冲区。
	for r.Context().Err() == nil {
		current, end := aof.WaitForData(epoch, offset, r.Context().Done())
		if epoch != current || aof.HealthError() != nil {
			w.Header().Set(repl.ResyncTrailer, "1")
			return
		}
		if end <= offset {
			return
		}
		if _, err := io.CopyN(w, f, end-offset); err != nil {
			return
		}
		if err := controller.Flush(); err != nil {
			return
		}
		offset = end
	}
}

func (s *Server) handleReplicationStatus(w http.ResponseWriter, r *http.Request) {
	isReplica := redis.ReplicaMode.Load()
	aof := s.AOF()
	resp := map[string]any{"aof_enabled": aof != nil && !isReplica}
	if isReplica {
		resp["role"] = "slave"
		if s.replicaStatus != nil {
			resp["replication"] = s.replicaStatus()
		}
	} else {
		resp["role"] = "master"
		if aof != nil {
			epoch, offset := aof.Position()
			resp["source_id"], resp["epoch"], resp["offset"] = s.sourceID, epoch, offset
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleReplicationPromote(w http.ResponseWriter, r *http.Request) {
	if !s.promoteMu.TryLock() {
		writeJSONError(w, http.StatusConflict, "promotion already in progress")
		return
	}
	defer s.promoteMu.Unlock()
	if s.promote == nil || !redis.ReplicaMode.Load() {
		writeJSONError(w, http.StatusBadRequest, "this node is not a replica")
		return
	}
	if s.stopping.Load() || s.manager.StorageError() != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replica storage unavailable")
		return
	}
	if s.replicaStatus == nil || !s.replicaStatus().Synchronized {
		writeJSONError(w, http.StatusConflict, repl.ErrNotSynchronized.Error())
		return
	}
	if err := s.promote(); err != nil {
		if errors.Is(err, repl.ErrNotSynchronized) {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		logger.Error("promotion failed", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "promotion failed, replica remains read-only")
		return
	}
	logger.Info("replica promoted to master")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"role": "master"})
}
