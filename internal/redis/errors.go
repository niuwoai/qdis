package redis

import "errors"

// 租户与配额相关的哨兵错误。
//
// 只保留有实际调用点的：ErrAuthRequired、ErrInvalidPassword 从未被使用
// （认证失败直接回 RESP 错误文案），ErrMemoryLimit 随 CheckMemory 一同删除
// （配额判断改用 hasRoomUnsafe，它在持锁上下文内工作并会触发淘汰）。
var (
	ErrTenantNotFound = errors.New("tenant not found")
	ErrTenantExists   = errors.New("tenant already exists")
	ErrRateLimit      = errors.New("rate limit exceeded")
	ErrTPSLimit       = errors.New("tps limit exceeded")
)
