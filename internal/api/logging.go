package api

import (
	"net/http"
	"time"

	"qlite-redis/internal/logger"
)

// responseWriter 包装 http.ResponseWriter 以捕获状态码和字节数
type responseWriter struct {
	http.ResponseWriter
	status  int
	written int64
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	n, err := rw.ResponseWriter.Write(b)
	rw.written += int64(n)
	return n, err
}

// Flush 透传给底层 writer。缺了它，包装后的 w 不再满足 http.Flusher，
// 复制流这类长连接端点会拿不到 flusher 而直接 500。
func (rw *responseWriter) Flush() {
	if f, ok := rw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap 让 http.ResponseController 能穿过本包装拿到原始 writer。
// 缺了它，长连接端点清不掉 WriteTimeout，连接会被服务器按时掐断。
func (rw *responseWriter) Unwrap() http.ResponseWriter { return rw.ResponseWriter }

// LoggingMiddleware 记录 API 请求（方法、路径、状态码、耗时、客户端 IP）
func LoggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		wrapped := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(wrapped, r)
		dur := time.Since(start)
		logger.L.Info("api_request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", wrapped.status,
			"duration_ms", dur.Milliseconds(),
			"client_ip", getClientIP(r),
		)
	})
}
