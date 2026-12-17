package main

import (
	"context"
	"embed"
	"flag"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

//go:embed web
var webFS embed.FS

func main() {
	var (
		addr       = flag.String("addr", env("ADDR", ":8080"), "监听地址")
		kubeconfig = flag.String("kubeconfig", env("KUBECONFIG", ""), "kubeconfig 路径，留空则使用 in-cluster 配置")
		interval   = flag.Duration("interval", 2*time.Second, "快照刷新周期")
		docs       = flag.String("docs", env("DOCS_DIR", "."), "README.md 与 docs/ 所在的仓库根目录")
		auditPath  = flag.String("audit-log", env("AUDIT_LOG", ""), "操作记录审计日志路径（JSON Lines），留空则只保留在内存")
	)
	flag.Parse()

	c, err := newCluster(*kubeconfig)
	if err != nil {
		log.Fatalf("初始化 k8s 客户端失败: %v", err)
	}
	app := newApp(c)
	app.docsRoot = *docs
	if *auditPath != "" {
		app.audit = newAuditLog(*auditPath)
		defer app.audit.close()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go app.run(ctx, *interval)
	// 潮汐窗口的「到点清场」：控制台自己删 preemptable Pod，不依赖 Volcano 的 shuffle。
	go app.runTideWatch(ctx)

	mux, err := routes(app)
	if err != nil {
		log.Fatalf("加载前端失败: %v", err)
	}

	log.Printf("算力池调度控制台已启动: http://%s （kubeconfig=%q, 刷新周期=%s）", *addr, *kubeconfig, *interval)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatal(err)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// routes 单独抽出来，方便本地用 fake apiserver 起同一套路由做端到端自测。
func routes(app *App) (*http.ServeMux, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/overview", app.handleOverview)
	mux.HandleFunc("GET /api/queues", app.handleQueues)
	mux.HandleFunc("GET /api/jobs", app.handleJobs)
	mux.HandleFunc("GET /api/nodes", app.handleNodes)
	mux.HandleFunc("GET /api/events", app.handleEvents)
	mux.HandleFunc("GET /api/audit", app.handleAudit)
	mux.HandleFunc("GET /api/meta", app.handleMeta)
	mux.HandleFunc("GET /api/web", app.handleWeb)
	mux.HandleFunc("GET /api/workloads", app.handleWorkloads)
	// 潮汐调度（TDM）的可配置入口：窗口写进 Volcano 调度器配置，节点打 revocable 标签。
	mux.HandleFunc("GET /api/tdm", app.handleTDMGet)
	mux.HandleFunc("POST /api/tdm", app.handleTDMSet)
	mux.HandleFunc("GET /api/jobs/{ns}/{name}", app.handleJobDetail)
	mux.HandleFunc("POST /api/jobs", app.handleSubmitJob)
	mux.HandleFunc("POST /api/jobs/{ns}/{name}/priority", app.handlePriority)
	mux.HandleFunc("POST /api/jobs/{ns}/{name}/evict", app.handleEvict)
	mux.HandleFunc("POST /api/jobs/{ns}/{name}/resume", app.handleResume)
	mux.HandleFunc("POST /api/queues", app.handleQueueCreate)
	mux.HandleFunc("POST /api/queues/{name}/state", app.handleQueueState)
	mux.HandleFunc("POST /api/queues/{name}/capability", app.handleQueueCapability)

	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		return nil, err
	}

	// 文档入口：/README.md 与 /docs/（评审在演示环境里要能直接打开）
	docs := app.docsHandler(app.docsRoot)
	mux.HandleFunc("GET /README.md", docs.ServeHTTP)
	mux.Handle("GET /docs/", docs)
	mux.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/docs/", http.StatusFound)
	})

	// 静态资源：页面与 live.js 都在 web/ 里，原样出去，后端不改写文件内容。
	// 全部 no-store，改完脚本刷新即生效。
	//
	// 但 no-store 只保证「下一次请求」拿新的：用户页面早就加载完了，点开「提交任务」
	// 跑的还是内存里那份旧 live.js，于是刚改的表单看起来「完全没变」（2026-12-16 实际踩到）。
	// 所以这里只在 HTTP 响应里给脚本引用加一个随进程启动时间变化的版本戳 ——
	// 原型文件一个字都不动，页面一开就拿到当前脚本。
	files := http.FileServer(http.FS(sub))
	scriptStamp := strconv.FormatInt(time.Now().UnixNano()/1e6, 36)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// 原型没有 favicon，浏览器默认会来要一次；回 204 而不是 404，
		// 免得控制台里挂着一条「加载失败」，被误当成接口坏了。
		if r.URL.Path == "/favicon.ico" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			if raw, err := fs.ReadFile(sub, "index.html"); err == nil {
				html := strings.ReplaceAll(string(raw), `src="/live.js"`, `src="/live.js?v=`+scriptStamp+`"`)
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.Header().Set("Cache-Control", "no-store")
				_, _ = io.WriteString(w, html)
				return
			}
		}
		w.Header().Set("Cache-Control", "no-store")
		files.ServeHTTP(w, r)
	})
	return mux, nil
}
