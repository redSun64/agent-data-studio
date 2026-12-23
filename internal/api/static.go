package api

import (
	"bytes"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strings"
)

func (s *Server) staticFS() fs.FS {
	if s.webFS != nil {
		return s.webFS
	}
	if s.cfg.WebDir != "" {
		return os.DirFS(s.cfg.WebDir)
	}
	return nil
}

func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/mcp/") {
		writeError(w, http.StatusNotFound, "not_found", "接口不存在")
		return
	}
	web := s.staticFS()
	if web == nil {
		writeError(w, http.StatusNotFound, "not_found", "页面资源未内置")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET")
		return
	}
	clean := path.Clean("/" + r.URL.Path)
	rel := strings.TrimPrefix(clean, "/")
	if rel == "" || rel == "." {
		rel = "index.html"
	}
	if strings.HasPrefix(rel, "api/") || strings.HasPrefix(rel, "mcp/") {
		writeError(w, http.StatusNotFound, "not_found", "接口不存在")
		return
	}
	data, err := fs.ReadFile(web, rel)
	if err != nil {
		// SPA fallback for client-side routes.
		data, err = fs.ReadFile(web, "index.html")
		if err != nil {
			writeError(w, http.StatusNotFound, "not_found", "页面不存在")
			return
		}
		rel = "index.html"
	}
	switch {
	case strings.HasPrefix(rel, "assets/"):
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	case rel == "index.html":
		w.Header().Set("Cache-Control", "no-cache")
		// The Go-served entrypoint is explicitly production; never let the UI
		// infer prototype mode from API failures.
		marker := []byte(`<script>window.__ADS_MODE__="production";</script>`)
		if bytes.Contains(data, []byte("__ADS_MODE__")) {
			// already injected
		} else if bytes.Contains(data, []byte("</head>")) {
			data = bytes.Replace(data, []byte("</head>"), append(marker, []byte("</head>")...), 1)
		} else {
			data = append(marker, data...)
		}
	}
	w.Header().Set("Content-Type", contentTypeFor(rel))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func contentTypeFor(name string) string {
	switch path.Ext(name) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".png":
		return "image/png"
	case ".ico":
		return "image/x-icon"
	case ".woff2":
		return "font/woff2"
	case ".woff":
		return "font/woff"
	case ".ttf":
		return "font/ttf"
	case ".wasm":
		return "application/wasm"
	default:
		return "application/octet-stream"
	}
}
