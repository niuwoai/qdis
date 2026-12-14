// Package web makes the production build available without a separate web server.
package web

import (
	"io/fs"
	"net/http"
)

// Handler 在纯 Go 构建中返回 nil，禁止启用不带确认页面的授权服务。
func Handler() http.Handler {
	if assets == nil {
		return nil
	}
	return http.HandlerFunc(serve)
}

var assets fs.FS

// 仅允许三个构建产物，不暴露目录列表、源文件或 sourcemap。
func serve(w http.ResponseWriter, r *http.Request) {
	asset := ""
	switch r.URL.Path {
	case "/admin/":
		asset = "index.html"
	case "/admin/app.js":
		asset = "app.js"
	case "/admin/app.css":
		asset = "app.css"
	default:
		http.NotFound(w, r)
		return
	}
	http.ServeFileFS(w, r, assets, "dist/"+asset)
}
