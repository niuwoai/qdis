package redis

import "errors"

var (
	ErrTenantNotFound = errors.New("tenant not found")
	ErrTenantExists   = errors.New("tenant already exists")
	ErrAuthRequired    = errors.New("authentication required")
	ErrInvalidPassword = errors.New("invalid password")
	ErrMemoryLimit      = errors.New("memory limit exceeded")
	ErrRateLimit        = errors.New("rate limit exceeded")
	ErrTPSLimit         = errors.New("tps limit exceeded")
)
