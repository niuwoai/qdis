package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/metrics"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// writeJSONError 输出统一格式的错误响应。
func writeJSONError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": message})
}

// CreateTenantRequest 创建租户请求
type CreateTenantRequest struct {
	InstanceID       string `json:"instance_id"`
	Password         string `json:"password"`
	MemoryLimitBytes int64  `json:"memory_limit_bytes"`
	QPSLimit         int    `json:"qps_limit"`
	TPSLimit         int    `json:"tps_limit"`
	// MaxmemoryPolicy 留空表示 noeviction，取值同 Redis 的 maxmemory-policy
	MaxmemoryPolicy string `json:"maxmemory_policy,omitempty"`
	StorageMode     string `json:"storage_mode,omitempty"`
}

// UpdateTenantRequest 更新租户请求
type UpdateTenantRequest struct {
	ConfigVersion    *string `json:"config_version,omitempty"`
	MemoryLimitBytes *int64  `json:"memory_limit_bytes,omitempty"`
	QPSLimit         *int    `json:"qps_limit,omitempty"`
	TPSLimit         *int    `json:"tps_limit,omitempty"`
	Password         *string `json:"password,omitempty"`
	MaxmemoryPolicy  *string `json:"maxmemory_policy,omitempty"`
}

// TenantResponse 租户响应
type TenantResponse struct {
	ConfigVersion    string    `json:"config_version"`
	InstanceID       string    `json:"instance_id"`
	MemoryLimitBytes int64     `json:"memory_limit_bytes"`
	QPSLimit         int       `json:"qps_limit"`
	TPSLimit         int       `json:"tps_limit"`
	MaxmemoryPolicy  string    `json:"maxmemory_policy"`
	StorageMode      string    `json:"storage_mode"`
	Status           string    `json:"status"`
	CreatedAt        time.Time `json:"created_at"`
}

// StatsResponse 统计响应
type StatsResponse struct {
	ConnectedClients int                `json:"connected_clients"`
	Requests         redis.RequestStats `json:"requests"`
	ConfigVersion    string             `json:"config_version"`
	InstanceID       string             `json:"instance_id"`
	UsedBytes        int64              `json:"used_bytes"`
	MemoryLimitBytes int64              `json:"memory_limit_bytes"`
	KeyCount         int                `json:"key_count"`
	QPSLimit         int                `json:"qps_limit"`
	TPSLimit         int                `json:"tps_limit"`
	MaxmemoryPolicy  string             `json:"maxmemory_policy"`
	StorageMode      string             `json:"storage_mode"`
	// EvictedKeys 累计因内存上限被淘汰的 key 数量，持续增长说明配额偏紧
	EvictedKeys int64 `json:"evicted_keys"`
}

// HealthResponse 健康检查响应
type HealthResponse struct {
	Status      string `json:"status"`
	RedisPort   string `json:"redis_port"`
	TenantCount int    `json:"tenant_count"`
}

// StatusResponse 全局状态响应
type StatusResponse struct {
	Requests redis.RequestStats `json:"requests"`
	metrics.HostMetrics
	DumpFileBytes         int64 `json:"dump_file_bytes"`
	TenantUsedBytes       int64 `json:"tenant_used_bytes"` // 兼容字段，与租户账面估算同源
	TenantEstimatedBytes  int64 `json:"tenant_estimated_bytes"`
	PebbleBlockCacheBytes int64 `json:"pebble_block_cache_bytes"`
	// QPS
	TotalQPS int `json:"total_qps"` // 当前总 QPS
}

// TenantStatusResponse 指定租户状态响应
type TenantStatusResponse struct {
	ConnectedClients int                `json:"connected_clients"`
	Requests         redis.RequestStats `json:"requests"`
	InstanceID       string             `json:"instance_id"`
	UsedBytes        int64              `json:"used_bytes"`
	MemoryLimit      int64              `json:"memory_limit_bytes"`
	CurrentQPS       int                `json:"current_qps"`
	QPSLimit         int                `json:"qps_limit"`
}

// RDBExportInfo RDB 导出元信息
type RDBExportInfo struct {
	Path       string
	SizeBytes  int64
	IsBackup   bool
	ExportName string
}

// Handlers API 处理器
type Handlers struct {
	manager         *redis.TenantManager
	redisPort       string
	persistencePath string
	statusAOFPath   string
	aof             *persistence.AOF
	rdb             *persistence.RDB
}

// NewHandlers 创建处理器
func NewHandlers(manager *redis.TenantManager, redisPort string, persistencePath string) *Handlers {
	return &Handlers{
		manager:         manager,
		redisPort:       redisPort,
		persistencePath: persistencePath,
	}
}

// SetAOF 设置 AOF 追加日志。
func (h *Handlers) SetAOF(aof *persistence.AOF) {
	h.aof = aof
}

// SetRDB 设置 RDB 管理器。
func (h *Handlers) SetRDB(rdb *persistence.RDB) {
	h.rdb = rdb
}

// CreateTenant 创建租户
func (h *Handlers) CreateTenant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req CreateTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "invalid request body"})
		return
	}

	if req.InstanceID == "" || req.Password == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "instance_id and password are required"})
		return
	}

	if req.MemoryLimitBytes <= 0 {
		req.MemoryLimitBytes = 67108864 // 默认 64MB（免费套餐）
	}
	if req.QPSLimit <= 0 {
		req.QPSLimit = 500 // 默认 500 QPS（免费套餐）
	}
	if req.TPSLimit <= 0 {
		req.TPSLimit = 100 // 默认 100 TPS（免费套餐）
	}
	policy, ok := redis.ParseEvictionPolicy(req.MaxmemoryPolicy)
	if !ok {
		writeJSONError(w, http.StatusBadRequest, "invalid maxmemory_policy, must be one of: "+
			strings.Join(redis.EvictionPolicyNames(), ", "))
		return
	}
	storageMode, ok := redis.ParseStorageMode(req.StorageMode)
	if !ok {
		writeJSONError(w, http.StatusBadRequest, "invalid storage_mode, must be disk_kv or memory")
		return
	}

	var tenant *redis.TenantStore
	if aof := h.aof; aof != nil {
		aof.Lock()
		defer aof.Unlock()
		if _, err := h.manager.GetTenant(req.InstanceID); !errors.Is(err, redis.ErrTenantNotFound) {
			if err == nil {
				writeJSONError(w, http.StatusConflict, "tenant already exists")
			} else {
				writeJSONError(w, http.StatusInternalServerError, "tenant lookup failed")
			}
			return
		}
		// 先在顺序屏障内准备完整租户，追加成功后才发布，避免回滚删除磁盘目录。
		tenant = h.manager.NewTenantForPersistence(req.InstanceID, req.Password, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit)
		if err := tenant.SetStorageMode(storageMode); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "tenant storage unavailable")
			return
		}
		tenant.SetEvictionPolicy(policy)
		if err := aof.AppendTenantCreateWithPolicyLocked(req.InstanceID, req.Password, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, storageMode, policy); err != nil {
			logger.Error("failed to append AOF tenant_create", "error", err)
			writeJSONError(w, http.StatusServiceUnavailable, "persistence unavailable")
			return
		}
		h.manager.SetTenant(tenant)
	} else {
		err := h.manager.CreateTenantWithPolicy(req.InstanceID, req.Password, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, storageMode, policy)
		if errors.Is(err, redis.ErrTenantExists) {
			writeJSONError(w, http.StatusConflict, "tenant already exists")
			return
		}
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "tenant creation failed")
			return
		}
		tenant, err = h.manager.GetTenant(req.InstanceID)
		if err != nil {
			writeJSONError(w, http.StatusNotFound, "tenant not found")
			return
		}
	}
	resp := tenantResponse(tenant, tenant.Config())

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
	logger.Info("tenant created", "instance_id", req.InstanceID)
}

// DeleteTenant 删除租户
func (h *Handlers) DeleteTenant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	instanceID := r.URL.Path[len("/api/v1/tenants/"):]
	if instanceID == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "instance_id is required"})
		return
	}

	if aof := h.aof; aof != nil {
		aof.Lock()
		defer aof.Unlock()
		if _, err := h.manager.GetTenant(instanceID); err != nil {
			writeJSONError(w, http.StatusNotFound, "tenant not found")
			return
		}
		if err := aof.AppendTenantDeleteLocked(instanceID); err != nil {
			logger.Error("failed to append AOF tenant_delete", "error", err)
			writeJSONError(w, http.StatusServiceUnavailable, "persistence unavailable")
			return
		}
	}

	err := h.manager.DeleteTenant(instanceID)
	if err != nil {
		if err == redis.ErrTenantNotFound {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "tenant not found"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
	logger.Info("tenant deleted", "instance_id", instanceID)
}

// GetTenant 查询租户
func (h *Handlers) GetTenant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	instanceID := r.URL.Path[len("/api/v1/tenants/"):]
	if instanceID == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "instance_id is required"})
		return
	}

	tenant, err := h.manager.GetTenant(instanceID)
	if err != nil {
		if err == redis.ErrTenantNotFound {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "tenant not found"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	resp := tenantResponse(tenant, tenant.Config())

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// GetTenantStats 获取租户统计
func (h *Handlers) GetTenantStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	path := r.URL.Path
	instanceID := path[len("/api/v1/tenants/") : len(path)-len("/stats")]

	tenant, err := h.manager.GetTenant(instanceID)
	if err != nil {
		if err == redis.ErrTenantNotFound {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "tenant not found"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	cfg := tenant.Config()
	resp := StatsResponse{
		Requests: tenant.RequestStats(), ConnectedClients: tenant.ConnectedClients(), ConfigVersion: cfg.Version,
		InstanceID:       tenant.InstanceID,
		UsedBytes:        tenant.GetUsedBytes(),
		MemoryLimitBytes: cfg.Memory,
		KeyCount:         tenant.GetKeyCount(),
		QPSLimit:         cfg.QPS,
		TPSLimit:         cfg.TPS,
		MaxmemoryPolicy:  cfg.Policy.String(),
		StorageMode:      string(tenant.StorageMode()),
		EvictedKeys:      tenant.EvictedKeys(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func tenantResponse(tenant *redis.TenantStore, cfg redis.TenantConfig) TenantResponse {
	return TenantResponse{InstanceID: tenant.InstanceID, ConfigVersion: cfg.Version, MemoryLimitBytes: cfg.Memory, QPSLimit: cfg.QPS, TPSLimit: cfg.TPS, MaxmemoryPolicy: cfg.Policy.String(), StorageMode: string(tenant.StorageMode()), Status: "active", CreatedAt: tenant.CreatedAt}
}

// UpdateTenant 更新租户配额

func (h *Handlers) UpdateTenant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPatch {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	instanceID := r.URL.Path[len("/api/v1/tenants/"):]
	if instanceID == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "instance_id is required"})
		return
	}

	var req UpdateTenantRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.MemoryLimitBytes == nil && req.QPSLimit == nil && req.TPSLimit == nil && req.MaxmemoryPolicy == nil && req.Password == nil {
		writeJSONError(w, http.StatusBadRequest, "no tenant configuration supplied")
		return
	}
	if req.MemoryLimitBytes != nil && *req.MemoryLimitBytes <= 0 {
		writeJSONError(w, http.StatusBadRequest, "memory_limit_bytes must be greater than 0")
		return
	}
	if req.QPSLimit != nil && *req.QPSLimit <= 0 {
		writeJSONError(w, http.StatusBadRequest, "qps_limit must be greater than 0")
		return
	}
	if req.TPSLimit != nil && *req.TPSLimit <= 0 {
		writeJSONError(w, http.StatusBadRequest, "tps_limit must be greater than 0")
		return
	}
	var policy *redis.EvictionPolicy
	if req.MaxmemoryPolicy != nil {
		parsed, ok := redis.ParseEvictionPolicy(*req.MaxmemoryPolicy)
		if !ok {
			writeJSONError(w, http.StatusBadRequest, "invalid maxmemory_policy, must be one of: "+
				strings.Join(redis.EvictionPolicyNames(), ", "))
			return
		}
		policy = &parsed
	}
	if req.Password != nil && *req.Password == "" {
		writeJSONError(w, http.StatusBadRequest, "password must not be empty")
		return
	}
	resp, used, err := h.patchTenant(instanceID, req, policy)
	switch {
	case errors.Is(err, redis.ErrTenantNotFound):
		writeJSONError(w, http.StatusNotFound, "tenant not found")
		return
	case errors.Is(err, redis.ErrConfigConflict):
		writeJSONError(w, http.StatusConflict, redis.ErrConfigConflict.Error())
		return
	case errors.Is(err, redis.ErrBelowUsage):
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]interface{}{"error": redis.ErrBelowUsage.Error(), "used_bytes": used})
		return
	case err != nil:
		logger.Error("failed to persist tenant_update", "error", err)
		writeJSONError(w, http.StatusServiceUnavailable, "persistence unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func (h *Handlers) patchTenant(id string, req UpdateTenantRequest, policy *redis.EvictionPolicy) (TenantResponse, int64, error) {
	aof := h.aof
	if aof != nil {
		aof.Lock()
		defer aof.Unlock()
	}
	tenant, err := h.manager.GetTenant(id)
	if err != nil {
		return TenantResponse{}, 0, err
	}
	patch := redis.TenantPatch{Version: req.ConfigVersion, Memory: req.MemoryLimitBytes, QPS: req.QPSLimit, TPS: req.TPSLimit, Password: req.Password, Policy: policy}
	cfg, used, err := h.manager.PatchTenant(id, patch, func() error {
		if current, _ := h.manager.GetTenant(id); current != tenant {
			return redis.ErrConfigConflict
		}
		if aof == nil {
			return nil
		}
		return aof.AppendTenantUpdateWithPolicyLocked(id, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, req.Password, policy)
	})
	return tenantResponse(tenant, cfg), used, err
}

// RewriteAOF 将边界状态折叠进 RDB，并保留边界后的 AOF 增量
func (h *Handlers) RewriteAOF(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if h.aof == nil || h.rdb == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": "AOF is not enabled"})
		return
	}
	if err := h.aof.Rewrite(h.rdb); err != nil {
		w.Header().Set("Content-Type", "application/json")
		if errors.Is(err, persistence.ErrRewriteInProgress) {
			w.WriteHeader(http.StatusConflict)
		} else {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// AOFConfigResponse 是 AOF 运行时配置与状态。
type AOFConfigResponse struct {
	LastAttempt      string `json:"last_rewrite_attempt_at,omitempty"`
	LastFailure      string `json:"last_rewrite_failure_at,omitempty"`
	LastDurationMS   int64  `json:"last_rewrite_duration_ms"`
	Failures         uint64 `json:"rewrite_failures"`
	PendingBytes     int64  `json:"pending_bytes"`
	AutoRewriteBytes int64  `json:"auto_rewrite_bytes"`
	RewriteRunning   bool   `json:"rewrite_running"`
	LastRewriteAt    string `json:"last_rewrite_at,omitempty"`
	AOFBytes         int64  `json:"aof_bytes"`
}

// AOFConfigUpdateRequest 是 PUT /api/v1/aof/config 的请求体。
// 用指针区分「未提供」与「显式设 0（关闭自动 rewrite）」。
type AOFConfigUpdateRequest struct {
	AutoRewriteBytes *int64 `json:"auto_rewrite_bytes"`
}

// AOFConfig 处理 GET/PUT /api/v1/aof/config：
// 查询与运行时调整自动 rewrite 阈值，无需重启进程。
func (h *Handlers) AOFConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if h.aof == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": "AOF is not enabled"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		// 直接落到下方的公共响应
	case http.MethodPut:
		var req AOFConfigUpdateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "invalid JSON body: " + err.Error()})
			return
		}
		if req.AutoRewriteBytes == nil {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "auto_rewrite_bytes is required"})
			return
		}
		if *req.AutoRewriteBytes < 0 {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "auto_rewrite_bytes must be >= 0 (0 disables auto rewrite)"})
			return
		}
		h.aof.SetAutoRewriteBytes(*req.AutoRewriteBytes)
		logger.Info("aof auto rewrite threshold updated", "bytes", *req.AutoRewriteBytes)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	st := h.aof.RewriteStatus()
	resp := AOFConfigResponse{AutoRewriteBytes: st.Threshold, RewriteRunning: st.Running, AOFBytes: st.Bytes, PendingBytes: st.Pending, Failures: st.Failures, LastDurationMS: st.Duration.Milliseconds()}
	if !st.Succeeded.IsZero() {
		resp.LastRewriteAt = st.Succeeded.Format(time.RFC3339Nano)
	}
	if !st.Attempted.IsZero() {
		resp.LastAttempt = st.Attempted.Format(time.RFC3339Nano)
	}
	if !st.Failed.IsZero() {
		resp.LastFailure = st.Failed.Format(time.RFC3339Nano)
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// Status 状态接口：返回空间占用、进程内存、磁盘、CPU 负载、当前 QPS；或按 instance_id 返回指定租户
func (h *Handlers) Status(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	instanceID := r.URL.Query().Get("instance_id")

	if instanceID != "" {
		// 指定租户
		tenant, err := h.manager.GetTenant(instanceID)
		if err != nil {
			if err == redis.ErrTenantNotFound {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				json.NewEncoder(w).Encode(map[string]string{"error": "tenant not found"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}

		cfg := tenant.Config()
		resp := TenantStatusResponse{
			Requests: tenant.RequestStats(), ConnectedClients: tenant.ConnectedClients(),
			InstanceID:  tenant.InstanceID,
			UsedBytes:   tenant.GetUsedBytes(),
			MemoryLimit: cfg.Memory,
			CurrentQPS:  tenant.RequestQPS(),
			QPSLimit:    cfg.QPS,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(resp)
		return
	}

	// 全局状态。优先使用当前已发布的持久化实例路径。
	paths := metrics.StoragePaths{RDB: h.persistencePath, AOF: h.statusAOFPath, DiskKV: h.manager.DiskKVBasePath()}
	if h.rdb != nil {
		paths.RDB = h.rdb.Path()
	}
	if h.aof != nil {
		paths.AOF = h.aof.Path()
	}
	estimated := h.manager.GetTotalUsedBytes()
	resp := StatusResponse{
		Requests:              h.manager.RequestStats(),
		HostMetrics:           metrics.GetHostMetricsForStorage(paths),
		DumpFileBytes:         metrics.DumpFileSize(paths.RDB),
		TenantUsedBytes:       estimated,
		TenantEstimatedBytes:  estimated,
		PebbleBlockCacheBytes: h.manager.PebbleBlockCacheBytes(),
		TotalQPS:              h.manager.GetTotalQPS(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// Health 健康检查
func (h *Handlers) Health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	resp := HealthResponse{
		Status:      "ok",
		RedisPort:   h.redisPort,
		TenantCount: h.manager.GetTenantCount(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// ExportRDB 导出当前 RDB 快照文件
func (h *Handlers) ExportRDB(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	info, err := h.findRDBExport()
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		if os.IsNotExist(err) {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "rdb snapshot not found"})
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, info.ExportName))
	w.Header().Set("X-RDB-Size-Bytes", fmt.Sprintf("%d", info.SizeBytes))
	if info.IsBackup {
		w.Header().Set("X-RDB-Backup", "true")
	}
	http.ServeFile(w, r, info.Path)
}

func (h *Handlers) findRDBExport() (*RDBExportInfo, error) {
	path := h.persistencePath
	info, err := os.Stat(path)
	if err == nil && !info.IsDir() {
		return &RDBExportInfo{
			Path:       path,
			SizeBytes:  info.Size(),
			ExportName: safeExportName(path),
		}, nil
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	bakPath := path + ".bak"
	bakInfo, bakErr := os.Stat(bakPath)
	if bakErr == nil && !bakInfo.IsDir() {
		return &RDBExportInfo{
			Path:       bakPath,
			SizeBytes:  bakInfo.Size(),
			IsBackup:   true,
			ExportName: safeExportName(bakPath),
		}, nil
	}
	if bakErr != nil {
		return nil, bakErr
	}
	return nil, os.ErrNotExist
}

func safeExportName(path string) string {
	name := filepath.Base(path)
	name = strings.ReplaceAll(name, `"`, "")
	if name == "." || name == string(filepath.Separator) || name == "" {
		return "dump.rdb"
	}
	return name
}
