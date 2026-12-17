package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// 评审 D1/D2/D3：超额提交必须是「排队」而不是「拒绝」。
// 一旦这里恢复成 409，模块 C 的承诺（超额只排队）和模块 D 的借用路径就同时死掉，
// 所以用测试把「200 + warning」钉住。
func TestSubmitOverQuotaQueuesInsteadOfReject(t *testing.T) {
	w := newWorld(t)
	cl := w.build(t)
	a := newApp(cl)
	mustSnapshot(t, a)

	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}

	// dept-a 的 capability 是 8，这次要 20 Pod × 2 卡 = 40 张。
	// 光「超过 nominal」已经不足以预警了：配额改成以集群上限为准后，超出部分由 Kueue 从集群空闲卡借，
	// 实测 8/8 的队列再交 1 卡作业照样立刻 Running。所以预警条件是「集群空闲卡也凑不出这次的最小可运行集」，
	// 40 张 > 集群 24 张，才会真的排到 WaitingForQuota。
	body := `{"name":"over-quota-probe","namespace":"gpu-pool","queue":"dept-a","replicas":20,"gpuPerPod":2,"minAvailable":20}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/jobs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("超额提交应被接受（排队），实际 %d: %s", rec.Code, rec.Body.String())
	}
	var out map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["ok"] != true {
		t.Fatalf("响应缺少 ok: %v", out)
	}
	warn, _ := out["warning"].(string)
	if warn == "" {
		t.Fatal("超额提交应当返回非阻塞提示（warning），否则用户不知道为什么一直排队")
	}
	if !strings.Contains(warn, "WaitingForQuota") {
		t.Fatalf("提示里要说清楚会排队，实际: %s", warn)
	}
	// 作业必须真的创建出来，否则「排队」无从谈起。
	// 现在的排队是 Kueue 的排队：作业对象 = PodGroup + batch Job(suspend=true)，
	// 所以两样都要在集群里，Job 还必须带着 LocalQueue 的 label（否则 Kueue 根本不管它）。
	obj, err := cl.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "over-quota-probe", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("超额作业没有被创建: %v", err)
	}
	// 这里的 fake 集群把 dynamic 与 typed 两套 store 分开，所以直接读 dynamic 对象本身。
	suspend, _, _ := unstructured.NestedBool(obj.Object, "spec", "suspend")
	if !suspend {
		t.Fatal("作业必须以 suspend=true 提交：准入前不能创建 Pod，否则就是「先造 Pod 再排队」")
	}
	if got := obj.GetLabels()["kueue.x-k8s.io/queue-name"]; got != "lq-dept-a" {
		t.Fatalf("Job 上缺少 Kueue 队列 label，实际 %q", got)
	}
	if _, err := cl.dyn.Resource(gvrPodGroup).Namespace("gpu-pool").Get(context.Background(), "over-quota-probe", metav1.GetOptions{}); err != nil {
		t.Fatalf("PodGroup 没建出来，Volcano 落地侧没有 gang 形状: %v", err)
	}
}

// 评审 D5：降级不能再被打回 100000。
func TestPriorityClassValueIsUsedForDowngrade(t *testing.T) {
	cl := mustClusterWithPriorityClasses(t)
	a := newApp(cl)

	up, err := a.priorityClassValue(context.Background(), "gpu-urgent")
	if err != nil || up != 100000 {
		t.Fatalf("gpu-urgent 应为 100000，实际 %d / %v", up, err)
	}
	down, err := a.priorityClassValue(context.Background(), "gpu-normal")
	if err != nil || down != 500 {
		t.Fatalf("gpu-normal 应为 500，实际 %d / %v —— 降级如果解不对就会打回最高优先级", down, err)
	}
	if _, err := a.priorityClassValue(context.Background(), "no-such-class"); err == nil {
		t.Fatal("不存在的 PriorityClass 必须报错，不能兜底成 0 或默认值")
	}
}

// 评审 D10：k8s 原生事件要有中文结论（原文留在 meta 里可追溯）。
//
// 口径变更（2026-12-16）：调度事件只围绕 PodGroup，Pod / Job 的原生事件不再进时间线，
// 所以这里只验证 PodGroup 的翻译与非 PodGroup 的拒收。
func TestKubeEventTranslated(t *testing.T) {
	cases := []struct {
		kind, reason, msg string
		want              string
	}{
		{"PodGroup", "NotReady", "PodGroup 未就绪, 4 minAvailable", "整组还没凑齐"},
		{"PodGroup", "Unschedulable", "8/8 tasks in gang unschedulable: 0/3 nodes are available: 3 Insufficient nvidia.com/gpu", "GPU 卡数不够"},
	}
	for _, c := range cases {
		got, ok := zhKubeEvent(c.kind, c.reason, c.msg)
		if !ok {
			t.Fatalf("%s/%s 没被翻译: %s", c.kind, c.reason, c.msg)
		}
		if !strings.Contains(got, c.want) {
			t.Fatalf("%s/%s 译文缺少 %q：%s", c.kind, c.reason, c.want, got)
		}
		for _, ascii := range []string{"minAvailable", "nodes are available"} {
			if strings.Contains(got, ascii) {
				t.Fatalf("%s/%s 译文里还留着英文原文: %s", c.kind, c.reason, got)
			}
		}
	}
	// Pod / Job 的事件不属于调度事件：不翻译，调用方也不会入库（jobScoped 只放行 podgroup）。
	for _, kind := range []string{"Pod", "Job", "VolcanoJob"} {
		if _, ok := zhKubeEvent(kind, "Created", "Created pod: x-worker-0"); ok {
			t.Fatalf("%s 的事件不该被当作调度事件翻译", kind)
		}
	}
	if jobScoped("job") || jobScoped("pod") || !jobScoped("podgroup") {
		t.Fatal("事件白名单必须只放行 podgroup（Job/Pod 的状态变化不上报）")
	}
}

// 评审 D13：文档入口必须能打开。
func TestDocsServed(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# 标题\n正文\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "docs", "01-architecture.md"), []byte("# 架构\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	a := &App{docsRoot: dir}
	mux := http.NewServeMux()
	h := a.docsHandler(dir)
	mux.HandleFunc("GET /README.md", h.ServeHTTP)
	mux.Handle("GET /docs/", h)

	for _, p := range []string{"/README.md", "/docs/", "/docs/01-architecture.md"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s = %d（评审点不到文档就是这个原因）", p, rec.Code)
		}
	}

	// 目录穿越不能把仓库外的东西读出来
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/docs/../../etc/passwd", nil))
	if rec.Code == http.StatusOK {
		t.Fatal("路径穿越必须被挡住")
	}
}

func mustClusterWithPriorityClasses(t *testing.T) *cluster {
	t.Helper()
	w := newWorld(t)
	cl := w.build(t)
	for _, pc := range []struct {
		name  string
		value int32
	}{{"gpu-urgent", 100000}, {"gpu-high", 1000}, {"gpu-normal", 500}, {"gpu-low", 100}} {
		_, err := cl.cs.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: pc.name},
			Value:      pc.value,
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
	return cl
}

// 卡位图必须按节点注解里的真实 deviceID 落位：注解说 fake-gpu-05，就得画在第 6 格，
// 不能按「按顺序占位」蒙一个第 1 格。注解缺失时才退回顺序填充（降级但不能空白）。
func TestSlotsFollowAllocationAnnotation(t *testing.T) {
	app := &App{}
	s := &snapshot{
		Nodes: []nodeInfo{{
			Name: "gpu-node-01", GPU: 8, Ready: true,
			Annotations: map[string]string{
				allocAnnotationKey: `{"gpu-pool/a":["fake-gpu-05"],"gpu-pool/b":["fake-gpu-00","fake-gpu-07"]}`,
			},
		}, {
			Name: "gpu-node-02", GPU: 8, Ready: true, // 没有注解 → 降级顺序填充
		}},
		Pods: []podSnapshot{
			{Name: "a", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
			{Name: "b", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 2},
			{Name: "c", Namespace: "gpu-pool", Node: "gpu-node-02", GPU: 2},
		},
	}
	views := app.nodeViews(s)
	if len(views) != 2 {
		t.Fatalf("节点数 %d", len(views))
	}
	n1 := views[0]
	if len(n1.Slots) != 8 {
		t.Fatalf("卡位数 %d", len(n1.Slots))
	}
	for idx, want := range map[int]string{0: "gpu-pool/b", 5: "gpu-pool/a", 7: "gpu-pool/b"} {
		if n1.Slots[idx].State != "used" || n1.Slots[idx].Pod != want {
			t.Fatalf("第 %d 格应为 used/%s，实际 %s/%s", idx+1, want, n1.Slots[idx].State, n1.Slots[idx].Pod)
		}
	}
	if n1.Slots[1].State != "free" {
		t.Fatalf("第 2 格应空着，实际 %s（说明又在按顺序填充）", n1.Slots[1].State)
	}
	if n2 := views[1]; n2.Slots[0].State != "used" || n2.Slots[1].State != "used" || n2.Slots[2].State != "free" {
		t.Fatalf("注解缺失时应顺序填充前 2 格，实际 %v", n2.Slots[:3])
	}
}

// 卡位不再有"故障"态：残留的旧注解 gpu-pool.fake/unhealthy 也必须被无视，
// 卡位只按 deviceID/顺序落位，八格全在、空闲数按空格算。
func TestFaultAnnotationIgnored(t *testing.T) {
	app := &App{}
	s := &snapshot{
		Nodes: []nodeInfo{{
			Name: "gpu-node-01", GPU: 8, Ready: true, UsedGPU: 2,
			Annotations: map[string]string{
				allocAnnotationKey:        `{"gpu-pool/a":["fake-gpu-00","fake-gpu-01"]}`,
				"gpu-pool.fake/unhealthy": `["fake-gpu-05"]`,
			},
		}},
		Pods: []podSnapshot{
			{Name: "a", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 2},
		},
	}
	n := app.nodeViews(s)[0]
	if len(n.Slots) != 8 {
		t.Fatalf("卡位数 %d", len(n.Slots))
	}
	for _, sl := range n.Slots {
		if sl.State != "used" && sl.State != "free" {
			t.Fatalf("第 %d 格出现了非 used/free 的状态：%s", sl.Index, sl.State)
		}
	}
	if n.Slots[0].State != "used" || n.Slots[1].State != "used" {
		t.Fatalf("前两格应被占，实际 %s/%s", n.Slots[0].State, n.Slots[1].State)
	}
	if n.Slots[5].State != "free" {
		t.Fatalf("第 6 格应空闲，实际 %s", n.Slots[5].State)
	}
	if n.Free != 6 {
		t.Fatalf("空闲数应为 8-2=6，实际 %d", n.Free)
	}
}

// 调度事件正文必须带卡数：占用几张、回收几张是最常被追问的数字。
func TestJobCards(t *testing.T) {
	cases := []struct {
		name string
		job  jobInfo
		want int64
	}{
		{"真实 Pod 求和优先", jobInfo{GPUTotal: 8, MinMember: 4, GPUPerPod: 2, Replicas: 4}, 8},
		{"还没 Pod 时用 minMember", jobInfo{MinMember: 4, GPUPerPod: 2, Replicas: 4}, 8},
		{"没有 minMember 时用副本数", jobInfo{Replicas: 3, GPUPerPod: 2}, 6},
		{"什么都没写", jobInfo{}, 0},
	}
	for _, c := range cases {
		if got := jobCards(c.job); got != c.want {
			t.Fatalf("%s：jobCards=%d，期望 %d", c.name, got, c.want)
		}
	}
}

// 短作业的 Inqueue→Running 常常发生在两次快照之间；首次观测就要落事件，且正文必须带卡数。
// 存量作业（进程起来之前创建）反过来不能补记，否则重启一次就刷一屏历史。
func TestDiffEmitsCardsOnPhaseChange(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	mk := func(phase string, running int64) *snapshot {
		s := &snapshot{Jobs: []jobInfo{{
			Name: "train-1", Namespace: "gpu-pool", PodGroup: "train-1",
			PodGroupPhase: phase, MinMember: 4, GPUPerPod: 2, Replicas: 4, Running: running,
			GPUTotal: running * 2, CreatedAt: time.Now().Add(-time.Minute),
			NodeNames: []string{"gpu-node-01"},
		}}}
		for i := int64(0); i < running; i++ {
			name := fmt.Sprintf("train-1-%d", i)
			s.Jobs[0].Pods = append(s.Jobs[0].Pods, name)
			s.Pods = append(s.Pods, podSnapshot{Name: name, Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 2})
		}
		return s
	}
	a.diff(mk("Inqueue", 0))
	a.diff(mk("Running", 4))
	evs := a.events.list(0)
	if len(evs) != 2 {
		t.Fatalf("期望 2 条事件，实际 %d 条：%+v", len(evs), evs)
	}
	if !strings.Contains(evs[0].Message, "需 8 张卡") {
		t.Fatalf("进入队列应写卡数，实际：%s", evs[0].Message)
	}
	if !strings.Contains(evs[1].Message, "共需 8 张") || !strings.Contains(evs[1].Message, "已落地 8 张") {
		t.Fatalf("落地应写已落地/共需卡数，实际：%s", evs[1].Message)
	}

	// 存量作业：首次观测不补记
	b := &App{events: newEventStore(), startedAt: time.Now()}
	s := mk("Running", 4)
	s.Jobs[0].CreatedAt = time.Now().Add(-time.Hour)
	b.diff(s)
	if n := len(b.events.list(0)); n != 0 {
		t.Fatalf("存量作业不应补记事件，实际 %d 条", n)
	}
}

// 事件正文要写清"占了哪几张卡"：卡位号来自节点注解里的真实 deviceID，连续段压成 #1-#4。
// dt2 那次误报：被抢占 2 秒后，PodGroup 上那条「2 Releasing」的 Unschedulable 被写成
// 「gang 无法满足」，同一条时间线里前后两条事件互相打架。
// 反过来，真卡在落地阶段的作业（已准入、Pod 已建、整组落不下）必须照旧报 gang——不能一锅端。
func TestGangEventOnlyWhileLanding(t *testing.T) {
	unsched := []conditionInfo{{Type: "Unschedulable", Status: "True", Reason: "NotEnoughResources",
		Message: "2/2 tasks in gang unschedulable: pod group is not ready, 2 Releasing, 2 minAvailable"}}

	// 1) 被抢占后重新排队：suspend、Pod 已删、PodGroup 还挂着旧条件 → 不许报 gang
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-time.Hour)}
	s := &snapshot{Jobs: []jobInfo{{
		Name: "dt2", Namespace: "gpu-pool", Kind: "Job", PodGroup: "dt2", Queue: "dept-a",
		Phase: "Pending", PodGroupPhase: "Pending", Suspended: true, MinMember: 2, Replicas: 2, GPUPerPod: 1,
		LastPreemptAt: time.Now().Add(-2 * time.Second), Preemptor: "dept-a",
		Conditions: unsched, CreatedAt: time.Now().Add(-time.Hour),
	}}}
	a.diff(s)
	for _, e := range a.events.list(0) {
		if strings.Contains(e.Message, "gang 无法满足") {
			t.Fatalf("被抢占的作业不该报 gang，实际事件：%s", e.Message)
		}
	}

	// 2) 准入成功、2 个 Pod 已建但整组落不下 → 必须报 gang，且时间取条件自己的时刻
	b := &App{events: newEventStore(), startedAt: time.Now().Add(-time.Hour)}
	since := time.Now().Add(-90 * time.Second).Truncate(time.Second)
	s2 := &snapshot{Jobs: []jobInfo{{
		Name: "dt1", Namespace: "gpu-pool", Kind: "Job", PodGroup: "dt1", Queue: "dept-d",
		Phase: "Pending", PodGroupPhase: "Pending", Admitted: true, MinMember: 2, Replicas: 2, GPUPerPod: 2,
		Pods: []string{"dt1-a", "dt1-b"},
		Conditions: []conditionInfo{{Type: "Unschedulable", Status: "True", Reason: "NotEnoughResources",
			Message: "2/2 tasks in gang unschedulable", Since: since}},
		CreatedAt: time.Now().Add(-time.Hour),
	}}}
	b.diff(s2)
	var found *Event
	for _, e := range b.events.list(0) {
		if strings.Contains(e.Message, "gang 无法满足") {
			ev := e
			found = &ev
		}
	}
	if found == nil {
		t.Fatalf("已准入且 Pod 已创建的作业必须报 gang，实际事件：%+v", b.events.list(0))
	}
	if !found.Time.Equal(since) {
		t.Fatalf("事件时间应取条件的 lastTransitionTime=%s，实际 %s", since, found.Time)
	}
}

// 原生 Unschedulable 事件被重放时，只有「作业此刻真在落地」才允许进时间线。
func TestStaleGangEventFiltering(t *testing.T) {
	s := &snapshot{Jobs: []jobInfo{
		{Name: "dt2", Namespace: "gpu-pool", Kind: "Job", PodGroup: "dt2", Suspended: true},
		{Name: "ocr", Namespace: "gpu-pool", Kind: "PodGroup"},
	}}
	rs := reasonsOf(s)
	if !staleGangEvent(s, rs, "dt2") {
		t.Fatalf("被抢占/待准入的作业，原生事件应判为遗留")
	}
	if staleGangEvent(s, rs, "ocr") {
		t.Fatalf("孤儿 PodGroup 没有准入这一层，条件是唯一事实，不应被过滤")
	}
	if !staleGangEvent(s, rs, "not-exist") {
		t.Fatalf("找不到宿主作业的 PodGroup 事件应判为遗留")
	}
}

func TestJobSlotTextRanges(t *testing.T) {
	s := &snapshot{
		Nodes: []nodeInfo{{
			Name: "gpu-node-01", GPU: 8, Ready: true,
			Annotations: map[string]string{allocAnnotationKey: `{"gpu-pool/a":["fake-gpu-00","fake-gpu-01","fake-gpu-04"],"gpu-pool/other":["fake-gpu-07"]}`},
		}},
		Pods: []podSnapshot{{Name: "a", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 3}},
	}
	got, exact := jobSlotText(s, jobInfo{Name: "a", Pods: []string{"a"}})
	if got != "gpu-node-01 卡位 #1-#2、#5" {
		t.Fatalf("卡位文案应为 gpu-node-01 卡位 #1-#2、#5，实际：%s", got)
	}
	if !exact {
		t.Fatalf("注解齐全时卡位应是真值（exact=true）")
	}

	// 注解缺失时按 Pod 顺序占位，从第一格起算；这条路径的格号是算出来的，必须标记 exact=false
	s2 := &snapshot{
		Nodes: []nodeInfo{{Name: "gpu-node-02", GPU: 8, Ready: true}},
		Pods:  []podSnapshot{{Name: "b", Namespace: "gpu-pool", Node: "gpu-node-02", GPU: 2}},
	}
	if got, exact := jobSlotText(s2, jobInfo{Name: "b", Pods: []string{"b"}}); got != "gpu-node-02 卡位 #1-#2" || exact {
		t.Fatalf("兜底占位应得到 #1-#2 且 exact=false，实际：%s exact=%v", got, exact)
	}

	// 没有 Pod 就没有卡位，返回空串（调用方回退为只写节点）
	if got, _ := jobSlotText(s, jobInfo{Name: "c"}); got != "" {
		t.Fatalf("没有 Pod 时应返回空串，实际：%s", got)
	}
}

// 落地事件必须带卡位号；整组结束时即使 Pod 已经不在了，也要用上次的卡位写"回收"。
func TestDiffEventCarriesSlots(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	nodes := []nodeInfo{
		{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
			allocAnnotationKey: `{"gpu-pool/at9-1":["fake-gpu-00"],"gpu-pool/at9-2":["fake-gpu-01"]}`}},
		{Name: "gpu-node-02", GPU: 8, Ready: true, Annotations: map[string]string{
			allocAnnotationKey: `{"gpu-pool/at9-3":["fake-gpu-06"]}`}},
	}
	base := jobInfo{
		Name: "at9", Namespace: "gpu-pool", PodGroup: "at9", Queue: "dept-a",
		MinMember: 3, GPUPerPod: 1, Replicas: 3, Running: 3, GPUTotal: 3,
		CreatedAt: time.Now().Add(-time.Minute),
		Pods:      []string{"at9-1", "at9-2", "at9-3"},
		NodeNames: []string{"gpu-node-01", "gpu-node-02"},
	}
	s := &snapshot{Nodes: nodes, Pods: []podSnapshot{
		{Name: "at9-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "at9-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "at9-3", Namespace: "gpu-pool", Node: "gpu-node-02", GPU: 1},
	}, Jobs: []jobInfo{func() jobInfo { j := base; j.PodGroupPhase = "Running"; return j }()}}
	a.diff(s)
	evs := a.events.list(0)
	if len(evs) != 1 {
		t.Fatalf("期望 1 条落地事件，实际 %d 条", len(evs))
	}
	if !strings.Contains(evs[0].Message, "gpu-node-01 卡位 #1-#2") || !strings.Contains(evs[0].Message, "gpu-node-02 卡位 #7") {
		t.Fatalf("落地事件应写清两台节点的卡位，实际：%s", evs[0].Message)
	}
	if !strings.Contains(evs[0].Message, "占用 3 张卡") {
		t.Fatalf("落地事件仍须带卡数，实际：%s", evs[0].Message)
	}

	// 整组结束：Pod 消失、注解清空，仍要按上次卡位写回收
	s2 := &snapshot{Nodes: []nodeInfo{
		{Name: "gpu-node-01", GPU: 8, Ready: true},
		{Name: "gpu-node-02", GPU: 8, Ready: true},
	}, Jobs: []jobInfo{func() jobInfo {
		j := base
		j.PodGroupPhase = "Completed"
		j.Pods, j.Running, j.GPUTotal = nil, 0, 0
		return j
	}()}}
	a.diff(s2)
	evs = a.events.list(0)
	if len(evs) != 2 {
		t.Fatalf("期望 2 条事件，实际 %d 条", len(evs))
	}
	var recycled string
	for _, ev := range evs {
		if strings.Contains(ev.Message, "回收") {
			recycled = ev.Message
		}
	}
	if !strings.Contains(recycled, "回收 3 张卡") || !strings.Contains(recycled, "原占 gpu-node-01 卡位 #1-#2") {
		t.Fatalf("回收事件应带上原占卡位，实际：%s", recycled)
	}
}

// 注解晚到时的两步式上报：落地只写节点 → 真值到齐再补一条「卡位落定」，且只补一次。
func TestSlotPendingEmitsFirmSetEvent(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	j := jobInfo{
		Name: "at9", Namespace: "gpu-pool", PodGroup: "at9", Queue: "dept-a",
		PodGroupPhase: "Running", MinMember: 2, GPUPerPod: 1, Replicas: 2, Running: 2, GPUTotal: 2,
		CreatedAt: time.Now().Add(-time.Minute), Pods: []string{"at9-1", "at9-2"},
		NodeNames: []string{"gpu-node-01"},
	}
	pods := []podSnapshot{
		{Name: "at9-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "at9-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
	}
	// 第一轮：注解还没写回
	a.diff(&snapshot{Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true}}, Pods: pods, Jobs: []jobInfo{j}})
	evs := a.events.list(0)
	if len(evs) != 1 {
		t.Fatalf("期望 1 条落地事件，实际 %d 条", len(evs))
	}
	if strings.Contains(evs[0].Message, "卡位") {
		t.Fatalf("注解未就绪时不该写卡位号，实际：%s", evs[0].Message)
	}
	if !strings.Contains(evs[0].Message, "gpu-node-01") || !strings.Contains(evs[0].Message, "已落地 2 张 / 共需 2 张") {
		t.Fatalf("应先按节点写，实际：%s", evs[0].Message)
	}

	// 第二轮：注解到齐，补一条卡位落定
	a.diff(&snapshot{
		Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
			allocAnnotationKey: `{"gpu-pool/at9-1":["fake-gpu-00"],"gpu-pool/at9-2":["fake-gpu-01"]}`}}},
		Pods: pods, Jobs: []jobInfo{j},
	})
	evs = a.events.list(0)
	var firm string
	for _, ev := range evs {
		if strings.Contains(ev.Message, "卡位落定") {
			firm = ev.Message
		}
	}
	if !strings.Contains(firm, "卡位落定：gpu-node-01 卡位 #1-#2，占用 2 张卡") {
		t.Fatalf("应补一条卡位落定事件，实际：%q", firm)
	}

	// 第三轮：状态没变，不该重复补
	a.diff(&snapshot{
		Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
			allocAnnotationKey: `{"gpu-pool/at9-1":["fake-gpu-00"],"gpu-pool/at9-2":["fake-gpu-01"]}`}}},
		Pods: pods, Jobs: []jobInfo{j},
	})
	n := 0
	for _, ev := range a.events.list(0) {
		if strings.Contains(ev.Message, "卡位落定") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("卡位落定只该补一次，实际 %d 条", n)
	}
}

// 分批落地（minMember 远小于 Pod 数）时，必须等**全部** Pod 到齐才写卡位：
// 半份卡位一旦被当成真值缓存，结束时会写出「回收 4 张卡（原占 2 个卡位）」这种自相矛盾的句子。
func TestSlotWaitsAllPodsThenRecyclesFullSet(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	pods := []podSnapshot{
		{Name: "dt1-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "dt1-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "dt1-3", Namespace: "gpu-pool", GPU: 1}, // 还没调度上
		{Name: "dt1-4", Namespace: "gpu-pool", GPU: 1},
	}
	base := jobInfo{
		Name: "dt1", Namespace: "gpu-pool", PodGroup: "dt1", Queue: "dept-d",
		PodGroupPhase: "Running", MinMember: 1, GPUPerPod: 1, Replicas: 4, Running: 2, GPUTotal: 4,
		CreatedAt: time.Now().Add(-time.Minute),
		Pods:      []string{"dt1-1", "dt1-2", "dt1-3", "dt1-4"},
		NodeNames: []string{"gpu-node-01"},
	}
	node01 := nodeInfo{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
		allocAnnotationKey: `{"gpu-pool/dt1-1":["fake-gpu-00"],"gpu-pool/dt1-2":["fake-gpu-01"]}`}}

	// 第一轮：只落了 2 个 Pod —— 不许写卡位，卡数必须区分已落地与共需
	a.diff(&snapshot{Nodes: []nodeInfo{node01}, Pods: pods, Jobs: []jobInfo{base}})
	evs := a.events.list(0)
	if len(evs) != 1 {
		t.Fatalf("期望 1 条落地事件，实际 %d 条", len(evs))
	}
	if strings.Contains(evs[0].Message, "卡位落定") {
		t.Fatalf("只落了一半时不该写「卡位落定」，实际：%s", evs[0].Message)
	}
	if !strings.Contains(evs[0].Message, "已落地 2 张 / 共需 4 张") {
		t.Fatalf("应写已落地/共需卡数，实际：%s", evs[0].Message)
	}
	// 卡位仍然要写：只写 kubelet 已认账的格号
	if !strings.Contains(evs[0].Message, "已确认卡位 gpu-node-01 卡位 #1-#2") {
		t.Fatalf("分批落地也要写已确认卡位，实际：%s", evs[0].Message)
	}

	// 第二轮：剩下 2 个落到 gpu-node-02，这才补「卡位落定」，且一次写满 4 个格号
	pods2 := []podSnapshot{
		pods[0], pods[1],
		{Name: "dt1-3", Namespace: "gpu-pool", Node: "gpu-node-02", GPU: 1},
		{Name: "dt1-4", Namespace: "gpu-pool", Node: "gpu-node-02", GPU: 1},
	}
	node02 := nodeInfo{Name: "gpu-node-02", GPU: 8, Ready: true, Annotations: map[string]string{
		allocAnnotationKey: `{"gpu-pool/dt1-3":["fake-gpu-00"],"gpu-pool/dt1-4":["fake-gpu-01"]}`}}
	j2 := base
	j2.NodeNames = []string{"gpu-node-01", "gpu-node-02"}
	a.diff(&snapshot{Nodes: []nodeInfo{node01, node02}, Pods: pods2, Jobs: []jobInfo{j2}})
	var firm string
	for _, ev := range a.events.list(0) {
		if strings.Contains(ev.Message, "卡位落定") {
			firm = ev.Message
		}
	}
	if !strings.Contains(firm, "gpu-node-01 卡位 #1-#2") || !strings.Contains(firm, "gpu-node-02 卡位 #1-#2") {
		t.Fatalf("全部落地后才该写满 4 个格号，实际：%q", firm)
	}

	// 第三轮：整组结束 —— 回收卡数必须与缓存里的格数一致
	j3 := j2
	j3.PodGroupPhase = "Completed"
	j3.Pods, j3.Running, j3.GPUTotal, j3.NodeNames = nil, 0, 0, nil
	a.diff(&snapshot{Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true}, {Name: "gpu-node-02", GPU: 8, Ready: true}}, Jobs: []jobInfo{j3}})
	var recycled string
	for _, ev := range a.events.list(0) {
		if strings.Contains(ev.Message, "回收") {
			recycled = ev.Message
		}
	}
	if !strings.Contains(recycled, "回收 4 张卡") || !strings.Contains(recycled, "gpu-node-01 卡位 #1-#2") || !strings.Contains(recycled, "gpu-node-02 卡位 #1-#2") {
		t.Fatalf("回收卡数与卡位必须同源，实际：%q", recycled)
	}
}

// 从没攒齐过卡位就结束（Pod 分批落地半途结束）：回收卡数按真实落地量写，不按请求总量。
func TestCompletedWithoutFullSlotsUsesLanded(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	pods := []podSnapshot{
		{Name: "et1-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "et1-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "et1-3", Namespace: "gpu-pool", GPU: 1},
	}
	j := jobInfo{
		Name: "et1", Namespace: "gpu-pool", PodGroup: "et1", Queue: "dept-d",
		PodGroupPhase: "Running", MinMember: 1, GPUPerPod: 1, Replicas: 3, Running: 2, GPUTotal: 3,
		CreatedAt: time.Now().Add(-time.Minute),
		Pods:      []string{"et1-1", "et1-2", "et1-3"},
	}
	a.diff(&snapshot{Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true}}, Pods: pods, Jobs: []jobInfo{j}})
	j.PodGroupPhase = "Completed"
	a.diff(&snapshot{Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true}}, Pods: pods, Jobs: []jobInfo{j}})
	var recycled string
	for _, ev := range a.events.list(0) {
		if strings.Contains(ev.Message, "回收") {
			recycled = ev.Message
		}
	}
	if !strings.Contains(recycled, "回收 2 张卡") {
		t.Fatalf("半途结束应按落地量报回收，实际：%q", recycled)
	}
}

// 短作业的 Pod 会陆续退出：分母必须用声明 Pod 数，剩 2 个在跑时不能算「整组落齐」。
func TestSlotExactUsesDeclaredPodCount(t *testing.T) {
	s := &snapshot{
		Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
			allocAnnotationKey: `{"gpu-pool/e-1":["fake-gpu-00"],"gpu-pool/e-2":["fake-gpu-01"]}`}}},
		Pods: []podSnapshot{
			{Name: "e-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
			{Name: "e-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		},
	}
	j := jobInfo{Name: "e", Pods: []string{"e-1", "e-2"}, TargetPods: 4}
	if got, exact := jobSlotText(s, j); exact || got == "" {
		t.Fatalf("声明 4 个 Pod、只活着 2 个时不算卡位真值，实际：%q exact=%v", got, exact)
	}
	j.TargetPods = 2
	if _, exact := jobSlotText(s, j); !exact {
		t.Fatalf("声明 2 个 Pod、2 个都已绑定，应为真值")
	}
}

// 整组从没落齐就结束：卡位照样要写，只是标明是「已确认卡位」，卡数按这几格算。
func TestCompletedWithConfirmedSlots(t *testing.T) {
	a := &App{events: newEventStore(), startedAt: time.Now().Add(-2 * time.Minute)}
	node := nodeInfo{Name: "gpu-node-01", GPU: 8, Ready: true, Annotations: map[string]string{
		allocAnnotationKey: `{"gpu-pool/ec-1":["fake-gpu-00"],"gpu-pool/ec-2":["fake-gpu-02"]}`}}
	pods := []podSnapshot{
		{Name: "ec-1", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "ec-2", Namespace: "gpu-pool", Node: "gpu-node-01", GPU: 1},
		{Name: "ec-3", Namespace: "gpu-pool", GPU: 1},
		{Name: "ec-4", Namespace: "gpu-pool", GPU: 1},
	}
	j := jobInfo{
		Name: "ec", Namespace: "gpu-pool", PodGroup: "ec", Queue: "dept-d",
		PodGroupPhase: "Running", MinMember: 1, GPUPerPod: 1, Replicas: 2, TargetPods: 4,
		Running: 2, GPUTotal: 4, CreatedAt: time.Now().Add(-time.Minute),
		Pods: []string{"ec-1", "ec-2", "ec-3", "ec-4"},
	}
	a.diff(&snapshot{Nodes: []nodeInfo{node}, Pods: pods, Jobs: []jobInfo{j}})
	j.PodGroupPhase = "Completed"
	a.diff(&snapshot{Nodes: []nodeInfo{{Name: "gpu-node-01", GPU: 8, Ready: true}}, Pods: pods, Jobs: []jobInfo{j}})
	var recycled string
	for _, ev := range a.events.list(0) {
		if strings.Contains(ev.Message, "回收") {
			recycled = ev.Message
		}
	}
	if !strings.Contains(recycled, "回收 2 张卡") || !strings.Contains(recycled, "已确认卡位 gpu-node-01 卡位 #1、#3") {
		t.Fatalf("结束时仍需写已确认卡位，实际：%q", recycled)
	}
}

// 卡位文案里的张数要能反算回来：#1-#2 是 2 张、#5 是 1 张。
func TestSlotTextCards(t *testing.T) {
	cases := map[string]int64{
		"":                        0,
		"gpu-node-01 卡位 #1":       1,
		"gpu-node-01 卡位 #1-#2、#5": 3,
		"gpu-node-01 卡位 #1-#2、gpu-node-02 卡位 #7": 3,
	}
	for in, want := range cases {
		if got := slotTextCards(in); got != want {
			t.Fatalf("%q：slotTextCards=%d，期望 %d", in, got, want)
		}
	}
}

// 区域硬亲和是**过滤**，不是打分：必须落成 Pod 模板上的 required nodeAffinity，
// 并且取值只能落在真实可用区上（写个 az9 会留下一个永远 Pending 的死作业）。
func TestSubmitZoneHardAffinity(t *testing.T) {
	w := newWorld(t)
	cl := w.build(t)
	a := newApp(cl)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	post := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/jobs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(rec, req)
		return rec
	}

	rec := post(`{"name":"hard-az1","namespace":"gpu-pool","queue":"dept-a","replicas":2,"gpuPerPod":1,"zoneHard":"az1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("硬亲和提交应成功，实际 %d: %s", rec.Code, rec.Body.String())
	}
	obj, err := cl.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "hard-az1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("作业没建出来: %v", err)
	}
	terms, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "affinity",
		"nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")
	if len(terms) != 1 {
		t.Fatalf("应写一组 required nodeAffinity，实际 %v", terms)
	}
	exprs, _ := terms[0].(map[string]interface{})["matchExpressions"].([]interface{})
	if len(exprs) != 1 {
		t.Fatalf("应只有一条 matchExpressions，实际 %v", exprs)
	}
	e := exprs[0].(map[string]interface{})
	vals, _ := e["values"].([]interface{})
	if e["key"] != "topology.zone" || e["operator"] != "In" || len(vals) != 1 || vals[0] != "az1" {
		t.Fatalf("硬亲和应是 topology.zone In [az1]，实际 %v", e)
	}
	if got := obj.GetAnnotations()["console.zone-hard"]; got != "az1" {
		t.Fatalf("Job 注解应记下硬亲和 az1，实际 %q", got)
	}
	// 硬亲和与软偏好是两种机制：硬亲和生效时不该再写「偏好某个区」的注解去和它打架。
	ann, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "template", "metadata", "annotations")
	if _, ok := ann["scheduler.zoneaware.volcano.sh/preferred-zone"]; ok {
		t.Fatalf("硬亲和不该同时写 preferred-zone 注解，实际 %v", ann)
	}

	// 不存在的可用区：直接 400，不建对象。
	if rec := post(`{"name":"hard-az9","namespace":"gpu-pool","queue":"dept-a","replicas":1,"gpuPerPod":1,"zoneHard":"az9"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("不存在的可用区应 400，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "az1") {
		t.Fatalf("报错里要列出可用区，实际 %s", rec.Body.String())
	}
	if _, err := cl.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "hard-az9", metav1.GetOptions{}); err == nil {
		t.Fatal("被拒绝的提交不该留下 Job 对象")
	}
}

// 控制台改配额会把 ClusterQueue.spec.preemption 整块 merge patch 覆盖掉，
// 之前覆盖进去的 reclaimWithinCohort 写死成 LowerPriority，把 YAML 里建好的 Any
// 悄悄降级了（cq-dept-c 就这么漂移的）。全员 priority=0 时 LowerPriority 抢不动平级，
// 回收永远不成立 → dept-c 的任务永久 WaitingForQuota。这条测试钉住 patch 走完之后
// 仍然是 Any，建队列和改配额两条路径都要覆盖。
func TestQueueWritesReclaimAny(t *testing.T) {
	w := newWorld(t)
	cl := w.build(t)
	a := newApp(cl)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}

	reclaimOf := func(cq string) string {
		obj, err := cl.dyn.Resource(gvrClusterQueue).Get(context.Background(), cq, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("读 %s 失败: %v", cq, err)
		}
		got, _, _ := unstructured.NestedString(obj.Object, "spec", "preemption", "reclaimWithinCohort")
		return got
	}

	// 改配额：dept-c 8 → 6，走的就是当年把 Any 覆盖成 LowerPriority 的那条 patch。
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/queues/dept-c/capability", strings.NewReader(`{"capability":6}`))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("改配额应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if got := reclaimOf("cq-dept-c"); got != "Any" {
		t.Fatalf("改配额后 reclaimWithinCohort 应保持 Any，实际 %q（LowerPriority 会让回收永远不生效）", got)
	}

	// 新建队列：同一份取值，也必须是 Any。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/queues", strings.NewReader(`{"name":"dept-f","dept":"新业务部","capability":2}`))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("新建队列应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if got := reclaimOf("cq-dept-f"); got != "Any" {
		t.Fatalf("新建队列的 reclaimWithinCohort 应为 Any，实际 %q", got)
	}
}

// 被驱逐/缩容中的 Pod（deletionTimestamp 非空）与结束的 Pod 都不能再算进卡数：
// 驱逐后 Job 立刻重建同名一批 Pod，旧 Pod 在 Terminating 期间与新的并存，
// 都算就会把 8 卡的作业报成「占用 16 张卡」。
func TestPodAliveSkipsTerminating(t *testing.T) {
	now := metav1.Now()
	cases := []struct {
		name string
		pod  corev1.Pod
		want bool
	}{
		{"Running", corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}}, true},
		{"Pending", corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}, true},
		{"Succeeded", corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}}, false},
		{"Failed", corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed}}, false},
		{"Terminating", corev1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}, false},
	}
	for _, c := range cases {
		if got := podAlive(c.pod); got != c.want {
			t.Fatalf("%s: podAlive=%v，期望 %v", c.name, got, c.want)
		}
	}
}

// 手动驱逐后作业必须显示成「已驱逐」，而不是继续显示 Pending。
// 这条断言挡的是语义混淆：suspend 只说明「还没被准入」，Kueue 一有空配额就会把它拉起来；
// 只有 Workload 也被停用（active=false）才算真的退出调度。
func TestPausedJobShowsEvictedState(t *testing.T) {
	a := newApp(nil)
	s := &snapshot{Jobs: []jobInfo{{
		Name: "paused-probe", Namespace: "gpu-pool", Kind: "Job", Phase: "Pending",
		Suspended: true, Paused: true, Replicas: 2, TargetPods: 2, GPUPerPod: 1, GPUTotal: 2,
	}}}

	views := a.jobViews(s, map[string]reasonResult{})
	if len(views) != 1 {
		t.Fatalf("want 1 job view, got %d", len(views))
	}
	if views[0].State != "已驱逐" {
		t.Fatalf("暂停作业的状态应为「已驱逐」，实际 %q（会把「退出调度」误显示成「排队等配额」）", views[0].State)
	}

	// 只挂 suspend、Workload 仍然 active：这是「等 Kueue 准入」，既不是已驱逐，
	// 也不该显示成 Pending——那时 Pod 一个都没建，Pending 会被读成「Pod 在等节点」。
	s.Jobs[0].Paused = false
	if got := a.jobViews(s, map[string]reasonResult{})[0].State; got != "待准入" {
		t.Fatalf("仅 suspend 的作业应显示「待准入」，实际 %q（会把「等准入」误显示成「Pod 在等节点」）", got)
	}

	// 被抢占的作业即使 suspend 也跟着变 true，也要保留 Preempted，别被「待准入」冲掉。
	s.Jobs[0].Phase = "Preempted"
	if got := a.jobViews(s, map[string]reasonResult{})[0].State; got != "Preempted" {
		t.Fatalf("被抢占的作业应保留 Preempted，实际 %q", got)
	}
}
