package main

import (
	"bytes"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestWebFS(t *testing.T) fs.FS {
	t.Helper()
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

// 页面元素必须和原型一致：五个页面容器、五张 KPI 卡、队列/任务/节点/事件四组渲染挂载点、
// 以及原型自己的 render* 函数。这里不放「字节完全一致」的断言——页面上允许的改动只有观感类文案
// （例如 <title> 去掉「· 原型」），结构、布局与注释都保持原型原样，改结构必须让这条测试红。
func TestPrototypeElementsPresent(t *testing.T) {
	page := string(indexHTML)
	must := []string{
		`id="page-overview"`, `id="page-queues"`, `id="page-jobs"`, `id="page-nodes"`, `id="page-events"`,
		`id="overviewBars"`, `id="queueRows"`, `id="jobRows"`, `id="nodeGrid"`,
		`id="overviewTimeline"`, `id="eventTimeline"`,
		`id="fQueue"`, `id="fState"`, `id="fKw"`,
		`function renderBars`, `function renderQueues`, `function renderJobs`,
		`function renderNodes`, `function renderTimeline`, `function stateTag`,
		`var NODES`, `var QUEUES`, `var JOBS`, `var EVENTS`,
	}
	for _, m := range must {
		if !strings.Contains(page, m) {
			t.Fatalf("原型页面缺少元素/函数 %q，说明结构被改坏了", m)
		}
	}
	// KPI 卡片数量沿用原型：4 张
	if n := strings.Count(page, `<div class="kpi">`); n != 4 {
		t.Fatalf("KPI 卡片应为 4 张，实际 %d", n)
	}
}

func TestInjectScriptKeepsPageIntact(t *testing.T) {
	out := injectScript(indexHTML, liveScriptTag)

	// 注入点必须在 </body> 之前，且原文其它字节一个不少
	i := bytes.LastIndex(out, []byte(liveScriptTag))
	if i < 0 {
		t.Fatal("没有注入 live.js")
	}
	rest := append(append([]byte{}, out[:i]...), out[i+len(liveScriptTag)+1:]...)
	if !bytes.Equal(rest, indexHTML) {
		t.Fatal("注入后去掉脚本标签，页面字节与原型不一致")
	}
	if !bytes.HasSuffix(bytes.TrimRight(out, "\n"), []byte("</body>\n</html>")) {
		t.Fatal("脚本标签插错位置：应位于 </body> 之前")
	}
}

func TestIndexServedWithDataLayer(t *testing.T) {
	a := &App{}
	h := a.staticHandler(newTestWebFS(t), indexHTML)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET / = %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `<script src="/live.js"></script>`) {
		t.Fatal("响应里没有数据层脚本")
	}
	if !strings.Contains(body, `id="overviewBars"`) || !strings.Contains(body, `id="eventTimeline"`) {
		t.Fatal("响应里缺少原型的渲染挂载点")
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("Content-Type = %q", ct)
	}
}
