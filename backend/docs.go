package main

import (
	"html"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// 文档入口。
//
// 评审在 8080 上找不到任何文档（/README.md、/docs 都是 404），只能看 UI——验收里「文档」那一项
// 就变成无法完成的动作。控制台是单二进制部署，文档不跟着走就会出现这种缺口，所以这里把
// README 与 docs/ 目录一起挂到一个可配置根目录下提供只读访问：
//
//	/README.md       → 根目录的 README.md
//	/docs            → 文档索引
//	/docs/01-architecture.md → 单篇（浏览器里按 pre 展示，?raw=1 取原文）
//
// 不用 embed 的原因：docs/ 在 backend 模块目录之外，go:embed 不允许 .. 路径；
// 而且文档改完不该要求重新编译二进制才能看到。
func (a *App) docsHandler(root string) http.Handler {
	if root == "" {
		root = "."
	}
	root, _ = filepath.Abs(root)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/")
		raw := r.URL.Query().Get("raw") != ""

		switch {
		case p == "README.md":
			serveDocFile(w, filepath.Join(root, "README.md"), "README", raw)
		case p == "docs" || p == "docs/":
			listDocs(w, filepath.Join(root, "docs"))
		case strings.HasPrefix(p, "docs/"):
			name := filepath.Clean(strings.TrimPrefix(p, "docs/"))
			if strings.Contains(name, "..") {
				http.Error(w, "非法路径", http.StatusBadRequest)
				return
			}
			serveDocFile(w, filepath.Join(root, "docs", name), name, raw)
		default:
			http.NotFound(w, r)
		}
	})
}

func serveDocFile(w http.ResponseWriter, path, title string, raw bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("<meta charset=utf-8><h3>文档不存在</h3><p>" + html.EscapeString(path) +
			"</p><p>控制台以 <code>-docs</code> 指定文档根目录（默认当前目录），部署时把 README.md 与 docs/ 一起放到该目录。</p>"))
		return
	}
	if raw {
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = w.Write(b)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(`<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>` + html.EscapeString(title) + `</title>
<style>body{margin:0;background:#f7f8fa;font:14px/1.7 -apple-system,"Segoe UI","Microsoft YaHei",sans-serif;color:#4b5563}
.bar{position:sticky;top:0;background:#fff;border-bottom:1px solid #e5e7eb;padding:10px 18px;display:flex;gap:14px;align-items:center}
.bar a{color:#2f54eb;text-decoration:none}.bar .sp{flex:1}
pre{margin:0;padding:18px 22px;white-space:pre-wrap;word-break:break-word;font:13px/1.75 ui-monospace,Menlo,Consolas,monospace;color:#111827}
</style></head><body>
<div class="bar"><b>` + html.EscapeString(title) + `</b><span class="sp"></span>
<a href="/docs">文档目录</a><a href="?raw=1">看原文</a><a href="/">返回控制台</a></div>
<pre>` + html.EscapeString(string(b)) + `</pre></body></html>`))
}

func listDocs(w http.ResponseWriter, dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("<meta charset=utf-8><h3>docs/ 目录不存在</h3><p>用 <code>-docs</code> 指定仓库根目录。</p>"))
		return
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".md") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)

	var b strings.Builder
	b.WriteString(`<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"><title>文档目录</title>
<style>body{margin:0;background:#f7f8fa;font:14px/1.7 -apple-system,"Segoe UI","Microsoft YaHei",sans-serif;color:#4b5563}
.bar{background:#fff;border-bottom:1px solid #e5e7eb;padding:10px 18px}
.bar a{color:#2f54eb;text-decoration:none}
ul{max-width:760px;margin:22px auto;background:#fff;border:1px solid #e5e7eb;border-radius:12px;padding:16px 26px}
li{margin:6px 0}li a{color:#2f54eb;text-decoration:none}code{color:#9ca3af}</style></head><body>
<div class="bar"><b>docs/</b> <a href="/">返回控制台</a> · <a href="/README.md">README</a></div><ul>`)
	for _, n := range names {
		b.WriteString(`<li><a href="/docs/` + html.EscapeString(n) + `">` + html.EscapeString(n) + `</a></li>`)
	}
	b.WriteString(`</ul></body></html>`)

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}
