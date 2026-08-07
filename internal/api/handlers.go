package api

import (
	"encoding/json"
	"errors"
	"fmt"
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
	MemoryLimitBytes *int64  `json:"memory_limit_bytes,omitempty"`
	QPSLimit         *int    `json:"qps_limit,omitempty"`
	TPSLimit         *int    `json:"tps_limit,omitempty"`
	Password         *string `json:"password,omitempty"`
	MaxmemoryPolicy  *string `json:"maxmemory_policy,omitempty"`
}

// TenantResponse 租户响应
type TenantResponse struct {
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
	InstanceID       string `json:"instance_id"`
	UsedBytes        int64  `json:"used_bytes"`
	MemoryLimitBytes int64  `json:"memory_limit_bytes"`
	KeyCount         int    `json:"key_count"`
	QPSLimit         int    `json:"qps_limit"`
	TPSLimit         int    `json:"tps_limit"`
	MaxmemoryPolicy  string `json:"maxmemory_policy"`
	StorageMode      string `json:"storage_mode"`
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
	// 空间占用
	DumpFileBytes   int64 `json:"dump_file_bytes"`   // 持久化文件大小
	TenantUsedBytes int64 `json:"tenant_used_bytes"` // 所有租户内存占用
	// 进程与主机
	ProcessMemBytes uint64  `json:"process_mem_bytes"` // 进程总内存（RSS）
	GoHeapBytes     uint64  `json:"go_heap_bytes"`     // Go 堆内存
	DiskFreeBytes   uint64  `json:"disk_free_bytes"`   // 磁盘剩余
	DiskTotalBytes  uint64  `json:"disk_total_bytes"`  // 磁盘总空间
	LoadAvg1        float64 `json:"load_avg_1"`        // CPU 1 分钟负载
	LoadAvg5        float64 `json:"load_avg_5"`
	LoadAvg15       float64 `json:"load_avg_15"`
	// QPS
	TotalQPS int `json:"total_qps"` // 当前总 QPS
}

// TenantStatusResponse 指定租户状态响应
type TenantStatusResponse struct {
	InstanceID  string `json:"instance_id"`
	UsedBytes   int64  `json:"used_bytes"`
	MemoryLimit int64  `json:"memory_limit_bytes"`
	CurrentQPS  int    `json:"current_qps"`
	QPSLimit    int    `json:"qps_limit"`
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

	if h.aof != nil {
		h.aof.Lock()
		defer h.aof.Unlock()
	}

	err := h.manager.CreateTenantWithStorageMode(req.InstanceID, req.Password, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, storageMode)
	if err != nil {
		if err == redis.ErrTenantExists {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{"error": "tenant already exists"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	if h.aof != nil {
		if err := h.aof.AppendTenantCreateWithStorageLocked(req.InstanceID, req.Password, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, storageMode); err != nil {
			logger.Error("failed to append AOF tenant_create", "error", err, "instance_id", req.InstanceID)
		}
	}

	tenant, _ := h.manager.GetTenant(req.InstanceID)
	tenant.SetEvictionPolicy(policy)
	resp := TenantResponse{
		InstanceID:       req.InstanceID,
		MemoryLimitBytes: req.MemoryLimitBytes,
		QPSLimit:         req.QPSLimit,
		TPSLimit:         req.TPSLimit,
		MaxmemoryPolicy:  policy.String(),
		StorageMode:      string(storageMode),
		Status:           "active",
		CreatedAt:        tenant.CreatedAt,
	}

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

	if h.aof != nil {
		h.aof.Lock()
		defer h.aof.Unlock()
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
	if h.aof != nil {
		if err := h.aof.AppendTenantDeleteLocked(instanceID); err != nil {
			logger.Error("failed to append AOF tenant_delete", "error", err, "instance_id", instanceID)
		}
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

	resp := TenantResponse{
		InstanceID:       tenant.InstanceID,
		MemoryLimitBytes: tenant.GetMemoryLimit(),
		QPSLimit:         tenant.GetQPSLimit(),
		TPSLimit:         tenant.GetTPSLimit(),
		MaxmemoryPolicy:  tenant.EvictionPolicy().String(),
		StorageMode:      string(tenant.StorageMode()),
		Status:           "active",
		CreatedAt:        tenant.CreatedAt,
	}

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

	resp := StatsResponse{
		InstanceID:       tenant.InstanceID,
		UsedBytes:        tenant.GetUsedBytes(),
		MemoryLimitBytes: tenant.GetMemoryLimit(),
		KeyCount:         tenant.GetKeyCount(),
		QPSLimit:         tenant.GetQPSLimit(),
		TPSLimit:         tenant.GetTPSLimit(),
		MaxmemoryPolicy:  tenant.EvictionPolicy().String(),
		StorageMode:      string(tenant.StorageMode()),
		EvictedKeys:      tenant.EvictedKeys(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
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

	var req UpdateTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "invalid request body"})
		return
	}

	if h.aof != nil {
		h.aof.Lock()
		defer h.aof.Unlock()
	}

	// 验证内存限制
	if req.MemoryLimitBytes != nil {
		if *req.MemoryLimitBytes <= 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "memory_limit_bytes must be greater than 0"})
			return
		}
		currentUsed := tenant.GetUsedBytes()
		if *req.MemoryLimitBytes < currentUsed {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"error":      "memory_limit_bytes cannot be less than current used bytes",
				"used_bytes": currentUsed,
			})
			return
		}
		tenant.SetMemoryLimit(*req.MemoryLimitBytes)
	}

	// 更新 QPS 限制
	if req.QPSLimit != nil {
		if *req.QPSLimit <= 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "qps_limit must be greater than 0"})
			return
		}
		tenant.SetQPSLimit(*req.QPSLimit)
	}

	// 更新 TPS 限制
	if req.TPSLimit != nil {
		if *req.TPSLimit <= 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "tps_limit must be greater than 0"})
			return
		}
		tenant.SetTPSLimit(*req.TPSLimit)
	}

	// 更新淘汰策略
	if req.MaxmemoryPolicy != nil {
		policy, ok := redis.ParseEvictionPolicy(*req.MaxmemoryPolicy)
		if !ok {
			writeJSONError(w, http.StatusBadRequest, "invalid maxmemory_policy, must be one of: "+
				strings.Join(redis.EvictionPolicyNames(), ", "))
			return
		}
		tenant.SetEvictionPolicy(policy)
	}

	// 更新密码
	if req.Password != nil {
		if *req.Password == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "password must not be empty"})
			return
		}
		tenant.SetPassword(*req.Password)
	}
	if h.aof != nil {
		if err := h.aof.AppendTenantUpdateLocked(instanceID, req.MemoryLimitBytes, req.QPSLimit, req.TPSLimit, req.Password); err != nil {
			logger.Error("failed to append AOF tenant_update", "error", err, "instance_id", instanceID)
		}
	}

	// 返回更新后的租户信息
	resp := TenantResponse{
		InstanceID:       tenant.InstanceID,
		MemoryLimitBytes: tenant.GetMemoryLimit(),
		QPSLimit:         tenant.GetQPSLimit(),
		TPSLimit:         tenant.GetTPSLimit(),
		MaxmemoryPolicy:  tenant.EvictionPolicy().String(),
		StorageMode:      string(tenant.StorageMode()),
		Status:           "active",
		CreatedAt:        tenant.CreatedAt,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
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

	minBytes, running, lastAt, aofBytes := h.aof.AutoRewriteStatus()
	resp := AOFConfigResponse{
		AutoRewriteBytes: minBytes,
		RewriteRunning:   running,
		AOFBytes:         aofBytes,
	}
	if !lastAt.IsZero() {
		resp.LastRewriteAt = lastAt.Format(time.RFC3339)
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

		resp := TenantStatusResponse{
			InstanceID:  tenant.InstanceID,
			UsedBytes:   tenant.GetUsedBytes(),
			MemoryLimit: tenant.GetMemoryLimit(),
			CurrentQPS:  tenant.GetCurrentQPS(),
			QPSLimit:    tenant.GetQPSLimit(),
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(resp)
		return
	}

	// 全局状态
	host := metrics.GetHostMetrics(h.persistencePath)
	dumpSize := metrics.DumpFileSize(h.persistencePath)

	resp := StatusResponse{
		DumpFileBytes:   dumpSize,
		TenantUsedBytes: h.manager.GetTotalUsedBytes(),
		ProcessMemBytes: host.ProcessMemBytes,
		GoHeapBytes:     host.GoHeapBytes,
		DiskFreeBytes:   host.DiskFreeBytes,
		DiskTotalBytes:  host.DiskTotalBytes,
		LoadAvg1:        host.LoadAvg1,
		LoadAvg5:        host.LoadAvg5,
		LoadAvg15:       host.LoadAvg15,
		TotalQPS:        h.manager.GetTotalQPS(),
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
