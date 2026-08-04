package api

import (
	"bufio"
	"encoding/json"
	"net/http"
	"os"
	"strconv"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

// 复制协议（主节点侧）
//
// AOF 文件即复制日志：追加点是全部变更（数据命令、租户控制面、淘汰 DEL）
// 的唯一收口，文件字节偏移即位点，Rewrite 递增世代号（epoch）。
//
//	POST /api/v1/replication/bootstrap
//	  触发一次 AOF rewrite（RDB 基线 + 边界后的 AOF 尾部），
//	  返回 {epoch, offset:0}。从节点随后经 GET /api/v1/rdb/export 拉快照。
//	GET  /api/v1/replication/stream?epoch=E&offset=N
//	  NDJSON 长连接：从位点 N 起回放 AOF 行并持续追尾。
//	  epoch 不符返回 409，从节点应重新 bootstrap（全量重同步）。

// handleReplicationBootstrap 处理 POST /api/v1/replication/bootstrap
func (s *Server) handleReplicationBootstrap(w http.ResponseWriter, r *http.Request) {
	if s.aof == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replication requires AOF: set AOF_ENABLED=true on master")
		return
	}
	if s.rdb == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replication requires RDB persistence")
		return
	}
	// Rewrite 让「边界快照 + 边界后尾部」成为原子对。后台折叠期间在线写
	// 仍会进入新 AOF，因此 bootstrap 必须从新世代的 0 开始拉流，不能返回
	// 当前文件末尾；否则会跳过快照边界后的全部写入。
	if err := s.aof.Rewrite(s.rdb); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "aof rewrite failed: "+err.Error())
		return
	}
	epoch, _ := s.aof.Position()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"epoch": epoch, "offset": int64(0)})
}

// handleReplicationStream 处理 GET /api/v1/replication/stream
func (s *Server) handleReplicationStream(w http.ResponseWriter, r *http.Request) {
	if s.aof == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "replication requires AOF on master")
		return
	}
	var reqEpoch, reqOffset int64
	if err := parseInt64Query(r, "epoch", &reqEpoch); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid epoch")
		return
	}
	if err := parseInt64Query(r, "offset", &reqOffset); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid offset")
		return
	}

	epoch, written := s.aof.Position()
	if reqEpoch != epoch || reqOffset > written {
		// 世代不符或位点越界（例如主节点重启后曾 rewrite）：要求全量重同步
		writeJSONError(w, http.StatusConflict, "stale replication position, full resync required")
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	// 复制流是长连接，必须摘掉服务器的 WriteTimeout。
	// 留着它的后果不是「慢」而是「错」：连接每 10 秒被掐一次，从节点每次
	// 重连都走全量重引导，主节点被迫反复 rewrite，数据量越大越糟。
	if err := clearWriteDeadline(w); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "cannot stream: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	f, err := os.Open(s.aof.Path())
	if err != nil {
		return
	}
	defer f.Close()
	if _, err := f.Seek(reqOffset, 0); err != nil {
		return
	}

	logger.Info("replica attached", "remote", r.RemoteAddr, "epoch", reqEpoch, "offset", reqOffset)
	reader := bufio.NewReaderSize(f, 256*1024)
	offset := reqOffset
	done := r.Context().Done()

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 && err == nil {
			if _, werr := w.Write(line); werr != nil {
				return
			}
			offset += int64(len(line))
			// 心跳式 flush：每行即时可见，从节点延迟由网络决定
			flusher.Flush()
			continue
		}
		// 读到文件尾（半行先不消费：等写完整行再发，NDJSON 不能发半条）
		if len(line) > 0 {
			if _, serr := f.Seek(offset, 0); serr != nil {
				return
			}
			reader.Reset(f)
		}
		newEpoch, _ := s.aof.WaitForData(reqEpoch, offset, done)
		if newEpoch != reqEpoch {
			// Rewrite 发生：本流的位点全部失效，断开让从节点重新引导
			logger.Info("replication epoch changed, dropping stream", "remote", r.RemoteAddr)
			return
		}
		select {
		case <-done:
			return
		default:
		}
	}
}

// handleReplicationStatus 处理 GET /api/v1/replication/status
func (s *Server) handleReplicationStatus(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{"aof_enabled": s.aof != nil}
	if redis.ReplicaMode.Load() {
		resp["role"] = "slave"
		// 从节点的位点来自复制进度，而非本地 AOF（从节点不写 AOF）
		if s.replicaStatus != nil {
			resp["replication"] = s.replicaStatus()
		}
	} else {
		resp["role"] = "master"
		if s.aof != nil {
			epoch, offset := s.aof.Position()
			resp["epoch"], resp["offset"] = epoch, offset
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// parseInt64Query 解析必填的 int64 查询参数。
func parseInt64Query(r *http.Request, name string, out *int64) error {
	v, err := strconv.ParseInt(r.URL.Query().Get(name), 10, 64)
	if err != nil {
		return err
	}
	*out = v
	return nil
}

// handleReplicationPromote 处理 POST /api/v1/replication/promote：从节点转主。
func (s *Server) handleReplicationPromote(w http.ResponseWriter, r *http.Request) {
	if s.promote == nil || !redis.ReplicaMode.Load() {
		writeJSONError(w, http.StatusBadRequest, "this node is not a replica")
		return
	}
	if err := s.promote(); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "promote failed: "+err.Error())
		return
	}
	logger.Info("replica promoted to master")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"role": "master"})
}
