package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

// 用内存文件系统单独验证静态路由，不依赖本地的生产构建目录。
func TestStaticRoutes(t *testing.T) {
	previous := assets
	t.Cleanup(func() { assets = previous })
	assets = nil
	if Handler() != nil {
		t.Fatal("console handler must be absent without assets")
	}
	assets = fstest.MapFS{
		"dist/index.html": &fstest.MapFile{Data: []byte("<main></main>")},
		"dist/app.css":    &fstest.MapFile{Data: []byte("main{}")},
		"dist/app.js":     &fstest.MapFile{Data: []byte("void 0")},
		"dist/app.js.map": &fstest.MapFile{Data: []byte("private map")},
	}
	for _, tc := range []struct {
		path, want, media string
	}{
		{"/admin/", "<main></main>", "text/html"},
		{"/admin/app.css", "main{}", "text/css"},
		{"/admin/app.js", "void 0", "javascript"},
		{"/admin/index.html", "", ""},
		{"/admin/app.js.map", "", ""},
		{"/admin/../app.js", "", ""},
		{"/dist/app.js", "", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if tc.want == "" {
				if recorder.Code != http.StatusNotFound || strings.Contains(recorder.Body.String(), "private map") {
					t.Fatal("unlisted resource was served")
				}
				return
			}
			if recorder.Code != http.StatusOK || recorder.Body.String() != tc.want || !strings.Contains(recorder.Header().Get("Content-Type"), tc.media) {
				t.Fatalf("unexpected static response, HTTP %d, media type %q", recorder.Code, recorder.Header().Get("Content-Type"))
			}
		})
	}
}
