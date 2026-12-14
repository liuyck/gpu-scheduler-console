package main

import (
	"context"
	"embed"
	"flag"
	"io/fs"
	"log"
	"net/http"
	"os"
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
	)
	flag.Parse()

	c, err := newCluster(*kubeconfig)
	if err != nil {
		log.Fatalf("初始化 k8s 客户端失败: %v", err)
	}
	app := newApp(c)
	app.docsRoot = *docs
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go app.run(ctx, *interval)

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
	mux.HandleFunc("GET /api/meta", app.handleMeta)
	mux.HandleFunc("GET /api/web", app.handleWeb)
	mux.HandleFunc("GET /api/workloads", app.handleWorkloads)
	mux.HandleFunc("GET /api/jobs/{ns}/{name}", app.handleJobDetail)
	mux.HandleFunc("POST /api/jobs", app.handleSubmitJob)
	mux.HandleFunc("POST /api/jobs/{ns}/{name}/priority", app.handlePriority)
	mux.HandleFunc("POST /api/jobs/{ns}/{name}/evict", app.handleEvict)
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

	mux.Handle("/", app.staticHandler(sub, indexHTML))
	return mux, nil
}
