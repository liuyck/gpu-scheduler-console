package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 调度事件 ≠ 操作记录：一次冻结只应该出现**一条**调度事件（快照 diff 出来的那条），
// 控制台自己的动作只进审计日志。上一版把动作也塞进事件环，页面上一秒出现了两条，
// 看着像点了两下、或者像解冻又冻回去。
func TestFreezeWritesAuditNotEvent(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a) // 基线快照：此时队列是 Open

	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/api/queues/dept-a/state", "application/json", strings.NewReader(`{"state":"Closed"}`))
	if err != nil {
		t.Fatalf("POST /api/queues/dept-a/state: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("冻结应 200，实际 %d", resp.StatusCode)
	}

	// 动作刚落，事件环里不该有任何控制台动作
	for _, ev := range a.events.list(0) {
		if ev.Source == "console-action" {
			t.Fatalf("控制台动作不该进调度事件流，实际有一条：%+v", ev)
		}
	}

	// 操作记录里有且只有一条 freeze，且是纯文本（页面/日志都不吃 HTML 标签）
	entries := a.audit.list(0)
	if len(entries) != 1 {
		t.Fatalf("冻结应记 1 条操作记录，实际 %d：%+v", len(entries), entries)
	}
	e := entries[0]
	if e.Action != "freeze" || e.Target != "queue/dept-a" || e.Result != "ok" {
		t.Fatalf("操作记录字段不对：%+v", e)
	}
	if !strings.Contains(e.Detail, "dept-a") || strings.Contains(e.Detail, "<") {
		t.Fatalf("操作记录应为纯文本且含对象名，实际 %q", e.Detail)
	}

	// 下一轮快照：队列/节点的 diff 已经不进事件流了（只留任务事件），
	// 所以「冻结」这件事在调度事件页里应该一条都不剩——它只属于操作记录。
	mustSnapshot(t, a)
	var queueEvents []Event
	for _, ev := range a.events.list(0) {
		if ev.Kind == "queue" || ev.Subject == "dept-a" {
			queueEvents = append(queueEvents, ev)
		}
	}
	if len(queueEvents) != 0 {
		t.Fatalf("队列状态变化不该进调度事件（只留任务事件），实际 %d 条：%+v", len(queueEvents), queueEvents)
	}
	if len(a.audit.list(0)) != 1 {
		t.Fatalf("快照不该往操作记录里写东西，实际 %d 条", len(a.audit.list(0)))
	}

	// /api/audit 页面接口按时间倒序返回
	var out struct {
		Entries []AuditEntry `json:"entries"`
	}
	r2, err := http.Get(srv.URL + "/api/audit?limit=10")
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Body.Close()
	if err := json.NewDecoder(r2.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out.Entries) != 1 || out.Entries[0].Action != "freeze" {
		t.Fatalf("/api/audit 应返回刚记的冻结，实际 %+v", out.Entries)
	}
}
