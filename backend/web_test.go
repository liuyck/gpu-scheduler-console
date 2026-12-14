package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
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

// 原型 index.html 的 SHA256（Scheduler/Scheduler/index.html，37,488 B）。
//
// 这条断言是「不得修改原型页面」的机器化证据：页面一旦被人手改一个字，这里立刻红。
// 数据层只能通过响应期注入的 /live.js 工作，不能回头改 markup。
const wantPrototypeSHA256 = "8D5CBAB90F44904BE46189D6A63A726A3A9D451B88AD808722E4B2BC62FDF52E"

func TestPrototypePageIsByteIdentical(t *testing.T) {
	sum := sha256.Sum256(indexHTML)
	if got := strings.ToUpper(hex.EncodeToString(sum[:])); got != wantPrototypeSHA256 {
		t.Fatalf("backend/web/index.html 已被修改：sha256=%s，原型是 %s", got, wantPrototypeSHA256)
	}
	if len(indexHTML) != 37488 {
		t.Fatalf("页面大小 %d B，原型是 37488 B", len(indexHTML))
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
