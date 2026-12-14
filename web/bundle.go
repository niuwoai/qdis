//go:build qdis_web

package web

import "embed"

//go:embed dist/index.html dist/app.css dist/app.js
var bundle embed.FS

func init() { assets = bundle }
