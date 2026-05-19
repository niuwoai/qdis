package logger

import (
	"log/slog"
	"os"
	"strings"
)

// L 全局 logger，在 Init 后使用
var L *slog.Logger

// Init 根据环境变量初始化 logger
// LOG_LEVEL: debug|info|warn|error，默认 info
// LOG_FORMAT: json|text，默认 json（生产环境推荐，便于收集）
func Init() {
	level := parseLevel(getEnv("LOG_LEVEL", "info"))
	format := strings.ToLower(getEnv("LOG_FORMAT", "json"))

	var handler slog.Handler
	opts := &slog.HandlerOptions{Level: level}
	if format == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	L = slog.New(handler)
	slog.SetDefault(L)
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// Info 记录 INFO 级别
func Info(msg string, args ...any) {
	current().Info(msg, args...)
}

// Warn 记录 WARN 级别
func Warn(msg string, args ...any) {
	current().Warn(msg, args...)
}

// Error 记录 ERROR 级别
func Error(msg string, args ...any) {
	current().Error(msg, args...)
}

// Debug 记录 DEBUG 级别
func Debug(msg string, args ...any) {
	current().Debug(msg, args...)
}

// With 返回带固定字段的 logger
func With(args ...any) *slog.Logger {
	return current().With(args...)
}

func current() *slog.Logger {
	if L != nil {
		return L
	}
	return slog.Default()
}
