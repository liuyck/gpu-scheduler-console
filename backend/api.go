package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// 队列名 / 作业名共用的合法性校验：K8s 的 DNS label 规则，拦住大小写和奇怪字符，
// 免得把 apiserver 的 422 当成 500 抛给前端。
var queueNameRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// normalizeQueueState 把 "open"/"OPEN" 归一成 "Open"，其余原样返回交给白名单判定。
func normalizeQueueState(v string) string {
	if v == "" {
		return ""
	}
	return strings.ToUpper(v[:1]) + strings.ToLower(v[1:])
}

type App struct {
	cluster *cluster
	events  *eventStore

	mu      sync.RWMutex
	snap    *snapshot
	reasons map[string]reasonResult
	lastErr string
}

func newApp(c *cluster) *App {
	return &App{cluster: c, events: newEventStore(), reasons: map[string]reasonResult{}}
}

func (a *App) run(ctx context.Context, interval time.Duration) {
	a.refresh(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.refresh(ctx)
		}
	}
}

func (a *App) refresh(ctx context.Context) {
	s, err := a.cluster.snapshot(ctx)
	if err != nil {
		a.mu.Lock()
		a.lastErr = err.Error()
		a.mu.Unlock()
		log.Printf("snapshot: %v", err)
		return
	}
	reasons := map[string]reasonResult{}
	for _, j := range s.Jobs {
		reasons[j.Namespace+"/"+j.Name] = explain(j, s)
	}
	a.mu.Lock()
	a.snap = s
	a.reasons = reasons
	a.lastErr = ""
	a.mu.Unlock()
	a.diff(s)
	a.ingestKubeEvents(ctx)
}

func (a *App) current() (*snapshot, map[string]reasonResult, string) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	var reasons map[string]reasonResult
	if a.reasons != nil {
		reasons = make(map[string]reasonResult, len(a.reasons))
		for k, v := range a.reasons {
			reasons[k] = v
		}
	}
	return a.snap, reasons, a.lastErr
}

// ---------------------------------------------------------------- 视图模型

type apiQueue struct {
	Name        string `json:"name"`
	Dept        string `json:"dept"`
	Capability  int64  `json:"capability"`
	Guarantee   int64  `json:"guarantee"`
	Used        int64  `json:"used"`
	Deserved    int64  `json:"deserved"`
	Borrowed    int64  `json:"borrowed"`
	Lendable    int64  `json:"lendable"`
	Pending     int64  `json:"pending"`
	Running     int64  `json:"running"`
	Inqueue     int64  `json:"inqueue"`
	State       string `json:"state"`
	Reclaimable bool   `json:"reclaimable"`
	Weight      int64  `json:"weight"`
	Queued      int64  `json:"queued"`
	// System 标记平台自用/聚合队列（Volcano 的 default 与 root）。
	// 它们不是部门队列：不参与「借用」统计，也不该被打上「超额」标签。
	System bool   `json:"system"`
	Role   string `json:"role"` // dept | system-default | root
}

type apiJob struct {
	Name          string   `json:"name"`
	Namespace     string   `json:"namespace"`
	Queue         string   `json:"queue"`
	Kind          string   `json:"kind"`
	Orphan        bool     `json:"orphan"`
	PodGroup      string   `json:"podGroup"`
	GPUPerPod     int64    `json:"gpuPerPod"`
	Replicas      int64    `json:"replicas"`
	MinMember     int64    `json:"minMember"`
	GPURequired   int64    `json:"gpuRequired"`
	GPUTotal      int64    `json:"gpuTotal"`
	Priority      int64    `json:"priority"`
	PriorityClass string   `json:"priorityClass"`
	State         string   `json:"state"`
	Nodes         []string `json:"nodes"`
	Pods          []string `json:"pods"`
	Running       int64    `json:"running"`
	Pending       int64    `json:"pending"`
	CreatedAt     string   `json:"createdAt"`
	CreatedISO    string   `json:"createdISO"`
	AgeSeconds    int64    `json:"ageSeconds"`
	Reason        string   `json:"reason"`
	ReasonCode    string   `json:"reasonCode"`
	ReasonLabel   string   `json:"reasonLabel"`
}

type apiSlot struct {
	Index int    `json:"index"`
	State string `json:"state"`
	Pod   string `json:"pod"`
}

type apiNode struct {
	Name          string            `json:"name"`
	GPU           int64             `json:"gpu"`
	Used          int64             `json:"used"`
	Free          int64             `json:"free"`
	Zone          string            `json:"zone"`
	Network       string            `json:"network"`
	Ready         bool              `json:"ready"`
	Unschedulable bool              `json:"unschedulable"`
	RevocableZone string            `json:"revocableZone"`
	Taints        []string          `json:"taints"`
	Labels        map[string]string `json:"labels"`
	Slots         []apiSlot         `json:"slots"`
}

func (a *App) queueViews(s *snapshot) []apiQueue {
	var out []apiQueue
	for _, q := range s.Queues {
		// root 是 Volcano 的聚合根，它的 allocated 等于全集群已分配，按队列展示只会制造
		// 「6 个队列、其中一个是全量镜像」的误解，所以直接从队列视图里剔除。
		if q.Name == "root" {
			continue
		}
		system := q.Name == "default"
		v := apiQueue{
			Name: q.Name, Dept: q.Dept, Capability: q.Capability, Guarantee: q.Guarantee,
			Used: q.Allocated, Deserved: q.Deserved, Pending: q.Pending, Running: q.Running,
			Inqueue: q.Inqueue, State: q.State, Reclaimable: q.Reclaimable, Weight: q.Weight,
			System: system,
		}
		v.Role = "dept"
		if system {
			v.Role = "system-default"
			if v.Dept == "" {
				v.Dept = "平台自用（Volcano 默认队列）"
			}
		}
		// borrowed/lendable 不是 Volcano 直接暴露的字段，这里用 deserved 做基准推导，
		// 推导规则写在 docs/02-prototype-gaps.md，前端会标注为「推导值」。
		//
		// 真实集群上的坑（v1.12 实测）：proportion 只把 deserved 回写到 root 队列，
		// 叶子队列的 spec/status.deserved 一直是空的。没有基准就把所有在跑的卡都算成
		// 「借用」，语义是错的，所以这里用保底份额 guarantee 兜底。
		deserved := q.Deserved
		if deserved == 0 {
			deserved = q.Guarantee
		}
		v.Deserved = deserved
		// 系统默认队列没有「份额」概念：它本来就不是部门配额的一部分，
		// 把它的 allocated 算成「跨队列借用」会让 KPI 变成一句假话。
		if !system {
			if q.Allocated > deserved {
				v.Borrowed = q.Allocated - deserved
			}
			if q.Capability > deserved {
				v.Lendable = q.Capability - deserved
			}
		}
		for _, j := range s.Jobs {
			if j.Queue == q.Name && j.Phase != "Completed" && j.Phase != "Failed" && j.Phase != "Aborted" {
				if j.Running >= j.MinMember && j.MinMember > 0 {
					continue
				}
				v.Queued++
			}
		}
		out = append(out, v)
	}
	return out
}

func (a *App) jobViews(s *snapshot, reasons map[string]reasonResult) []apiJob {
	var out []apiJob
	for _, j := range s.Jobs {
		r := reasons[j.Namespace+"/"+j.Name]
		state := j.Phase
		if state == "" {
			state = "Pending"
		}
		if state == "Pending" || state == "Restarting" || state == "Inqueue" {
			if a.recentPreempt(j.Name) {
				state = "Preempted"
			}
		}
		minMember := j.MinMember
		if minMember == 0 {
			minMember = j.Replicas
		}
		if minMember == 0 {
			minMember = 1
		}
		gpuPerPod := j.GPUPerPod
		if gpuPerPod == 0 {
			gpuPerPod = 1
		}
		gpuTotal := j.GPUTotal
		if gpuTotal == 0 {
			gpuTotal = j.Replicas * gpuPerPod
		}
		pending := j.Pending
		if pending < 0 {
			pending = 0
		}
		out = append(out, apiJob{
			Name: j.Name, Namespace: j.Namespace, Queue: j.Queue, Kind: j.Kind, Orphan: j.Orphan,
			PodGroup:  j.PodGroup,
			GPUPerPod: gpuPerPod, Replicas: j.Replicas, MinMember: minMember,
			GPURequired: minMember * gpuPerPod, GPUTotal: gpuTotal,
			Priority: j.Priority, PriorityClass: j.PriorityCls,
			State: state, Nodes: j.NodeNames, Pods: j.Pods, Running: j.Running, Pending: pending,
			CreatedAt: j.CreatedAt.Format("01-02 15:04"), CreatedISO: j.CreatedAt.Format(time.RFC3339),
			AgeSeconds: int64(time.Since(j.CreatedAt).Seconds()),
			Reason:     r.Detail, ReasonCode: r.Code, ReasonLabel: r.Label,
		})
	}
	return out
}

// recentPreempt 用事件流判断任务最近是否被抢占
func (a *App) recentPreempt(name string) bool {
	for _, ev := range a.events.list(120) {
		if ev.Subject != name {
			continue
		}
		if ev.Level != "err" {
			continue
		}
		if strings.Contains(ev.Message, "驱逐") || strings.Contains(ev.Message, "抢占") ||
			strings.Contains(strings.ToLower(ev.Meta), "preempt") {
			if time.Since(ev.Time) < 15*time.Minute {
				return true
			}
		}
	}
	return false
}

func (a *App) nodeViews(s *snapshot) []apiNode {
	var out []apiNode
	for _, n := range s.Nodes {
		v := apiNode{
			Name: n.Name, GPU: n.GPU, Used: n.UsedGPU, Free: n.freeGPU(), Zone: n.Zone,
			Network: n.Network, Ready: n.Ready, Unschedulable: n.Unschedulable,
			RevocableZone: n.RevocableZone, Taints: n.Taints, Labels: n.Labels,
		}
		// 卡位分配：k8s 不暴露「具体用了第几张卡」，这里按 Pod 的请求数量顺序占位，
		// 语义是「逻辑卡位占用」，不是物理 GPU index（见 docs/02）。
		filled := int64(0)
		for _, p := range s.Pods {
			if p.Node != n.Name || p.GPU <= 0 {
				continue
			}
			for k := int64(0); k < p.GPU && filled < n.GPU; k++ {
				v.Slots = append(v.Slots, apiSlot{Index: int(filled + 1), State: "used", Pod: p.Namespace + "/" + p.Name})
				filled++
			}
		}
		for ; filled < n.GPU; filled++ {
			st := "free"
			if !n.Ready {
				st = "fault"
			}
			v.Slots = append(v.Slots, apiSlot{Index: int(filled + 1), State: st})
		}
		out = append(out, v)
	}
	return out
}

// ---------------------------------------------------------------- handlers

func (a *App) handleOverview(w http.ResponseWriter, r *http.Request) {
	s, reasons, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "集群快照尚未就绪: " + errMsg})
		return
	}
	type totals struct {
		GPU         int64   `json:"gpu"`
		Used        int64   `json:"used"`
		Free        int64   `json:"free"`
		Nodes       int     `json:"nodes"`
		CardsPerNod int     `json:"cardsPerNode"`
		Utilization float64 `json:"utilization"`
		QueuedJobs  int     `json:"queuedJobs"`
		QueuedGPU   int64   `json:"queuedGpu"`
		Borrowed    int64   `json:"borrowed"`
		Lendable    int64   `json:"lendable"`
	}
	type sched struct {
		Name    string   `json:"name"`
		Version string   `json:"version"`
		Pods    []string `json:"pods"`
		Healthy bool     `json:"healthy"`
	}
	queues := a.queueViews(s)
	jobs := a.jobViews(s, reasons)

	var t totals
	t.Nodes = len(s.Nodes)
	for _, n := range s.Nodes {
		t.GPU += n.GPU
		t.Used += n.UsedGPU
		if int(n.GPU) > t.CardsPerNod {
			t.CardsPerNod = int(n.GPU)
		}
	}
	t.Free = t.GPU - t.Used
	if t.GPU > 0 {
		t.Utilization = float64(t.Used) / float64(t.GPU)
	}
	for _, j := range jobs {
		if j.State == "Pending" || j.State == "Preempted" {
			t.QueuedJobs++
			t.QueuedGPU += j.GPURequired
		}
	}
	for _, q := range queues {
		if q.System {
			continue
		}
		t.Borrowed += q.Borrowed
		t.Lendable += q.Lendable
	}

	// 一条「口径告警」：Kueue 准入后创建的 Pod 如果没有带 volcano.sh/queue-name 注解，
	// 会落到 Volcano 的 default 队列，部门配额对它完全失效。这不是 UI 问题，必须显式暴露。
	warnings := append([]string{}, s.Problems...)
	for _, q := range queues {
		if q.System && q.Used > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"系统默认队列占用 %d 张卡：有工作负载没绑定部门队列（Kueue 准入的 Pod 需带 volcano.sh/queue-name 注解），部门配额对它们不生效",
				q.Used))
		}
	}

	out := map[string]interface{}{
		"updatedAt": time.Now().Format(time.RFC3339),
		"totals":    t,
		"scheduler": sched{Name: "volcano", Version: s.SchedulerVer, Pods: s.SchedulerPods, Healthy: len(s.SchedulerPods) > 0},
		"queues":    queues,
		"jobs":      jobs,
		"workloads": a.workloadViews(s),
		"events":    a.events.list(8),
		"warnings":  warnings,
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *App) handleQueues(w http.ResponseWriter, r *http.Request) {
	s, _, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": errMsg})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"queues": a.queueViews(s)})
}

func (a *App) handleJobs(w http.ResponseWriter, r *http.Request) {
	s, reasons, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": errMsg})
		return
	}
	views := a.jobViews(s, reasons)
	if q := r.URL.Query().Get("queue"); q != "" {
		filtered := views[:0:0]
		for _, v := range views {
			if v.Queue == q {
				filtered = append(filtered, v)
			}
		}
		views = filtered
	}
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit 必须是正整数"})
			return
		}
		if n < len(views) {
			views = views[:n]
		}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"jobs": views, "total": len(views)})
}

// workloadViews 把 Kueue 的 Workload 暴露出来：没有这一层，模块 J（Kueue × Volcano 分工）
// 在界面上完全没有可验收的对象——PodGroup 只能说明 Volcano 收到了什么，
// 说明不了「Kueue 有没有准入」。
func (a *App) workloadViews(s *snapshot) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(s.Workloads))
	for _, w := range s.Workloads {
		out = append(out, map[string]interface{}{
			"name": w.Name, "namespace": w.Namespace, "localQueue": w.Queue,
			"clusterQueue": w.ClusterQ, "admitted": w.Admitted, "quotaReserved": w.QuotaRes,
			"gpuAllocated": w.GPU,
			"ownerKind":    w.OwnerKind, "ownerName": w.OwnerName,
			"conditions": w.Conditions,
			"createdAt":  w.CreatedAt.Format("01-02 15:04"),
		})
	}
	return out
}

func (a *App) handleWorkloads(w http.ResponseWriter, r *http.Request) {
	s, _, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": errMsg})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"workloads":  a.workloadViews(s),
		"apiVersion": s.WorkloadAPIVer,
	})
}

func (a *App) handleNodes(w http.ResponseWriter, r *http.Request) {
	s, _, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": errMsg})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"nodes": a.nodeViews(s)})
}

func (a *App) handleEvents(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"events": a.events.list(limit)})
}

func (a *App) handleJobDetail(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	s, reasons, _ := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "快照未就绪"})
		return
	}
	for i, j := range s.Jobs {
		if j.Namespace != ns || j.Name != name {
			continue
		}
		r2 := reasons[ns+"/"+name]
		// 详情与列表共用同一个视图模型（apiJob），避免「列表 1 卡、详情 0 卡」这种两套算法。
		view := a.jobViews(&snapshot{Jobs: []jobInfo{j}, Queues: s.Queues, Nodes: s.Nodes, Pods: s.Pods}, map[string]reasonResult{ns + "/" + name: r2})[0]
		view.Pods = j.Pods
		cmds := []string{}
		switch j.Kind {
		case "VolcanoJob":
			cmds = append(cmds,
				fmt.Sprintf("kubectl -n %s get vcjob %s -o yaml", ns, name),
				fmt.Sprintf("kubectl -n %s get pods -l volcano.sh/job-name=%s -o wide", ns, name))
		case "Job":
			cmds = append(cmds,
				fmt.Sprintf("kubectl -n %s get job %s -o yaml", ns, name),
				fmt.Sprintf("kubectl -n %s get pods -l job-name=%s -o wide", ns, name))
		}
		if j.PodGroup != "" {
			cmds = append(cmds, fmt.Sprintf("kubectl -n %s get podgroup %s -o yaml", ns, j.PodGroup))
		}
		cmds = append(cmds, fmt.Sprintf("kubectl -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep %s", name))

		writeJSON(w, http.StatusOK, map[string]interface{}{
			"job":            view,
			"index":          i,
			"reason":         r2,
			"conditions":     j.Conditions,
			"evidenceSource": "对象 status / Queue.status / Pod 绑定结果 / Node.allocatable",
			"kubectl":        cmds,
		})
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("job %s/%s not found", ns, name)})
}

// 置顶：把作业的优先级提到最高，parity 上等价于业务里的「插队」。
// 真正决定 Volcano 排序的是 PodGroup.spec.priority，所以这条一定得改；
// VolcanoJob 额外把 priorityClassName 改掉，让后续重建的 Pod 也带上。
func (a *App) handlePriority(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	s, _, _ := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "快照未就绪"})
		return
	}
	job, found := findJob(s, ns, name)
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("job %s/%s not found", ns, name)})
		return
	}

	body := struct {
		PriorityClass string `json:"priorityClass"`
		Priority      int64  `json:"priority"`
	}{}
	// 只有真正解出字段时才套默认值：早期版本把默认值写在结构体初始化里，
	// 客户端显式传 "priorityClass": "" 会把默认值覆盖成空串，事件里就出现
	// 「优先级提升到 」（后面空白）这种半句话。
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体必须是 JSON"})
		return
	}
	if body.PriorityClass == "" {
		body.PriorityClass = "gpu-urgent"
	}
	if body.Priority == 0 {
		body.Priority = 100000
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	var actions []string
	var notFound, failed []string
	if job.Kind == "VolcanoJob" {
		_, err := a.cluster.dyn.Resource(gvrVcJob).Namespace(ns).Patch(ctx, name,
			types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"priorityClassName":%q}}`, body.PriorityClass)),
			metav1.PatchOptions{})
		switch {
		case err == nil:
			actions = append(actions, "vcjob.spec.priorityClassName="+body.PriorityClass)
		case apierrors.IsNotFound(err):
			notFound = append(notFound, "vcjob")
		default:
			failed = append(failed, "vcjob: "+err.Error())
		}
	}

	pending := ""
	if job.PodGroup != "" {
		_, err := a.cluster.dyn.Resource(gvrPodGroup).Namespace(ns).Patch(ctx, job.PodGroup,
			types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"priority":%d}}`, body.Priority)),
			metav1.PatchOptions{})
		switch {
		case err == nil:
			actions = append(actions, fmt.Sprintf("podgroup/%s.spec.priority=%d", job.PodGroup, body.Priority))
		case apierrors.IsNotFound(err):
			notFound = append(notFound, "podgroup")
		default:
			failed = append(failed, "podgroup: "+err.Error())
		}
	} else {
		pending = "该作业还没有 PodGroup（Pod 未创建），只有下次调度时才会带上优先级"
	}

	if len(actions) == 0 {
		if len(notFound) > 0 && len(failed) == 0 {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "目标对象在集群里已不存在: " + strings.Join(notFound, ", ")})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "patch failed: " + strings.Join(failed, "; ")})
		return
	}

	msg := fmt.Sprintf("<b>%s</b> 被手动置顶，优先级提升到 %s（%d）", name, body.PriorityClass, body.Priority)
	if pending != "" {
		msg += "；" + pending
	}
	a.events.add(Event{Time: time.Now(), Level: "warn", Kind: "action", Subject: name,
		Message: msg, Meta: "操作来源：控制台；Volcano 下一轮 session 生效", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "applied": actions, "note": pending})
}

func findJob(s *snapshot, ns, name string) (jobInfo, bool) {
	for _, j := range s.Jobs {
		if j.Namespace == ns && j.Name == name {
			return j, true
		}
	}
	return jobInfo{}, false
}

// 驱逐：删除该任务的 Pod，由控制器重建并重新排队。
// 对 Kueue 管控的 batch Job，删 Pod 会被 job controller 立刻重建（等价于「重启」），
// 语义上仍可用来演示「重新排队」，但要在事件里说清楚。
func (a *App) handleEvict(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	s, _, _ := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "快照未就绪"})
		return
	}
	job, found := findJob(s, ns, name)
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("job %s/%s not found", ns, name)})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	// 两种作业的 Pod 标签不一样，必须分别查（label selector 不支持 OR）。
	seen := map[string]bool{}
	var pods []corev1.Pod
	for _, sel := range []string{"volcano.sh/job-name=" + name, "job-name=" + name} {
		list, err := a.cluster.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: sel})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		for _, p := range list.Items {
			if !seen[p.Name] {
				seen[p.Name] = true
				pods = append(pods, p)
			}
		}
	}
	if len(pods) == 0 {
		writeJSON(w, http.StatusConflict, map[string]interface{}{
			"ok": false, "deleted": 0,
			"error": "该任务当前没有运行中的 Pod（可能挂了 suspend、已完成，或 PodGroup 还没有宿主 Job），没有可驱逐对象",
		})
		return
	}

	deleted := 0
	for _, p := range pods {
		if err := a.cluster.cs.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{}); err == nil {
			deleted++
		}
	}
	if deleted == 0 {
		// 别再「删了 0 个还报成功」：那会让事件链里留下一条假证据。
		writeJSON(w, http.StatusInternalServerError, map[string]interface{}{
			"ok": false, "deleted": 0, "error": "删除请求全部失败（详见 apiserver 审计日志）",
		})
		return
	}
	a.events.add(Event{Time: time.Now(), Level: "err", Kind: "action", Subject: name,
		Message: fmt.Sprintf("<b>%s</b>（%s）被手动驱逐，删除 %d 个 Pod", name, job.Kind, deleted),
		Meta:    "操作来源：控制台；Pod 由控制器重建后重新进入 gang 判定", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "deleted": deleted})
}

// liveQueue 直接向 apiserver 读一个队列，不走 2 秒快照缓存。
// 写操作（冻结、改配额、提交作业）必须用实时值判定，否则刚建的队列会被报成 404，
// 刚解冻的队列还会被判成「冻结中」。
func (a *App) liveQueue(ctx context.Context, name string) (queueInfo, error) {
	item, err := a.cluster.dyn.Resource(gvrQueue).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return queueInfo{}, err
	}
	return parseQueue(item), nil
}

// 冻结 / 解冻队列
func (a *App) handleQueueState(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body := struct {
		State string `json:"state"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.State == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "state 必填：Open / Closed / Closing"})
		return
	}
	// 白名单必要：Volcano 不会校验 status.state 的取值，写什么就存什么。
	// 不拦的话一次拼写错误就能把队列写成 "Bogus"，控制器读到非法状态后行为不可预期，
	// 而且这个值会被控制台当成「非 Open」渲染成「已冻结」，事件流里还会留下脏记录。
	state := normalizeQueueState(body.State)
	allowed := map[string]bool{"Open": true, "Closed": true, "Closing": true}
	if !allowed[state] {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("非法队列状态 %q：只接受 Open / Closed / Closing", body.State),
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	if _, err := a.liveQueue(ctx, name); err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// Volcano v1.12 把队列状态搬到了 status 子资源（spec.state 已从 CRD 里删掉，
	// 直接 patch spec.state 会被 apiserver 当 unknown field 静默丢弃，看起来"操作成功但没生效"）。
	// 所以这里走 status 子资源，并在关闭时给出真实反馈。
	_, err := a.cluster.dyn.Resource(gvrQueue).Patch(ctx, name, types.MergePatchType,
		[]byte(fmt.Sprintf(`{"status":{"state":%q}}`, state)), metav1.PatchOptions{}, "status")
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	lv := "warn"
	msg := fmt.Sprintf("队列 <b>%s</b> 状态 Open → %s（冻结：新提交的作业会被 admission webhook 拒绝，已运行的 Pod 不受影响）", name, state)
	if state == "Open" {
		lv = "ok"
		msg = fmt.Sprintf("队列 <b>%s</b> 解冻，恢复接收新作业", name)
	}
	a.events.add(Event{Time: time.Now(), Level: lv, Kind: "action", Subject: name,
		Message: msg,
		Meta:    "操作来源：控制台；目标：Queue." + name + ".status.state", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "state": state})
}

// 新建队列：原型里的入口，演示「配额从哪来」比只读展示更有说服力。
func (a *App) handleQueueCreate(w http.ResponseWriter, r *http.Request) {
	body := struct {
		Name        string `json:"name"`
		Dept        string `json:"dept"`
		Capability  int64  `json:"capability"`
		Guarantee   int64  `json:"guarantee"`
		Weight      int64  `json:"weight"`
		Reclaimable *bool  `json:"reclaimable"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体必须是 JSON"})
		return
	}
	if !queueNameRe.MatchString(body.Name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "队列名必须是合法 DNS label（小写字母/数字/-）"})
		return
	}
	if body.Capability <= 0 || body.Capability > 1024 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "capability 必须是 1..1024 的整数（单位：张卡）"})
		return
	}
	if body.Guarantee < 0 || body.Guarantee > body.Capability {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "guarantee 必须在 0..capability 之间"})
		return
	}
	if body.Weight <= 0 {
		body.Weight = 1
	}
	reclaimable := true
	if body.Reclaimable != nil {
		reclaimable = *body.Reclaimable
	}
	obj := map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "Queue",
		"metadata": map[string]interface{}{
			"name":   body.Name,
			"labels": map[string]interface{}{"console.department": body.Name},
		},
		"spec": map[string]interface{}{
			"weight":      body.Weight,
			"reclaimable": reclaimable,
			"capability":  map[string]interface{}{gpuResource: fmt.Sprintf("%d", body.Capability)},
			"guarantee": map[string]interface{}{
				"resource": map[string]interface{}{gpuResource: fmt.Sprintf("%d", body.Guarantee)},
			},
		},
	}
	meta := map[string]interface{}{"name": body.Name}
	if body.Dept != "" {
		// 中文不能做 label 值，部门名放 annotation（真实 apiserver 会直接拒绝非 ASCII label）。
		meta["annotations"] = map[string]interface{}{"console.department": body.Dept}
	}
	obj["metadata"] = meta

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	_, err := a.cluster.dyn.Resource(gvrQueue).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("queue %q 已存在", body.Name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	a.events.add(Event{Time: time.Now(), Level: "info", Kind: "action", Subject: body.Name,
		Message: fmt.Sprintf("新建队列 <b>%s</b>：capability=%d 张，guarantee=%d 张", body.Name, body.Capability, body.Guarantee),
		Meta:    "操作来源：控制台；Queue 创建后由 Volcano 控制器补 status", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "name": body.Name})
}

// 改配额：capability 是硬上限，改它等价于重新划隔离边界
func (a *App) handleQueueCapability(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body := struct {
		Capability *int64 `json:"capability"`
		Guarantee  *int64 `json:"guarantee"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || (body.Capability == nil && body.Guarantee == nil) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "至少提供 capability 或 guarantee"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	cur, err := a.liveQueue(ctx, name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	patch := map[string]interface{}{"spec": map[string]interface{}{}}
	spec := patch["spec"].(map[string]interface{})
	if body.Capability != nil {
		if *body.Capability <= 0 || *body.Capability > 1024 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "capability 必须是 1..1024 的整数"})
			return
		}
		spec["capability"] = map[string]interface{}{gpuResource: fmt.Sprintf("%d", *body.Capability)}
	}
	if body.Guarantee != nil {
		cap := cur.Capability
		if body.Capability != nil {
			cap = *body.Capability
		}
		if *body.Guarantee < 0 || *body.Guarantee > cap {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "guarantee 必须在 0..capability 之间"})
			return
		}
		spec["guarantee"] = map[string]interface{}{"resource": map[string]interface{}{gpuResource: fmt.Sprintf("%d", *body.Guarantee)}}
	}
	b, _ := json.Marshal(patch)
	if _, err := a.cluster.dyn.Resource(gvrQueue).Patch(ctx, name, types.MergePatchType, b, metav1.PatchOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	msg := fmt.Sprintf("队列 <b>%s</b> 配额已修改", name)
	if body.Capability != nil {
		msg += fmt.Sprintf("：capability %d → %d 张", cur.Capability, *body.Capability)
	}
	if body.Guarantee != nil {
		msg += fmt.Sprintf("；guarantee → %d 张", *body.Guarantee)
	}
	a.events.add(Event{Time: time.Now(), Level: "warn", Kind: "action", Subject: name,
		Message: msg, Meta: "操作来源：控制台；capability 是硬上限，调小不会驱逐已在跑的 Pod", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true})
}

// 提交任务：从界面造负载。原型里有这个入口，而它恰好是演示 A/D/E/F 的前置条件
// （没有新作业就永远没有排队、借用、gang 待满足的现场）。
func (a *App) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	body := struct {
		Name         string `json:"name"`
		Namespace    string `json:"namespace"`
		Queue        string `json:"queue"`
		Replicas     int64  `json:"replicas"`
		GPUPerPod    int64  `json:"gpuPerPod"`
		CPU          string `json:"cpu"`
		Memory       string `json:"memory"`
		MinAvailable int64  `json:"minAvailable"`
		PriorityCls  string `json:"priorityClass"`
		Image        string `json:"image"`
		Zone         string `json:"zone"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体必须是 JSON"})
		return
	}
	if !queueNameRe.MatchString(body.Name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "任务名必须是合法 DNS label（小写字母/数字/-）"})
		return
	}
	if body.Replicas < 1 || body.Replicas > 256 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "replicas 必须在 1..256"})
		return
	}
	if body.GPUPerPod < 1 || body.GPUPerPod > 8 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "gpuPerPod 必须在 1..8"})
		return
	}
	if body.Namespace == "" {
		body.Namespace = "gpu-pool"
	}
	if body.CPU == "" {
		body.CPU = "100m"
	}
	if body.Memory == "" {
		body.Memory = "64Mi"
	}
	if body.Image == "" {
		body.Image = "busybox:1.36"
	}
	if body.MinAvailable == 0 {
		body.MinAvailable = body.Replicas
	}
	if body.MinAvailable > body.Replicas {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "minAvailable 不能大于 replicas（gang 永远满足不了）"})
		return
	}
	if body.PriorityCls == "" {
		body.PriorityCls = "gpu-normal"
	}

	s, _, _ := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "快照未就绪"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	q, err := a.liveQueue(ctx, body.Queue)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", body.Queue)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if queueFrozen(q.State) {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": fmt.Sprintf("队列 %s 处于 %s，Volcano 的 admission webhook 会直接拒绝新作业（先解冻）", q.Name, q.State),
		})
		return
	}
	if _, exists := findJob(s, body.Namespace, body.Name); exists {
		writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("job %s/%s 已存在", body.Namespace, body.Name)})
		return
	}

	podAnn := map[string]interface{}{"volcano.sh/queue-name": body.Queue}
	podMeta := map[string]interface{}{"annotations": podAnn}
	if body.Zone != "" {
		podAnn["scheduler.zoneaware.volcano.sh/preferred-zone"] = body.Zone
	}
	var nodeSelector map[string]interface{}
	if body.Zone != "" {
		nodeSelector = map[string]interface{}{"topology.zone": body.Zone}
	}
	obj := map[string]interface{}{
		"apiVersion": "batch.volcano.sh/v1alpha1",
		"kind":       "Job",
		"metadata": map[string]interface{}{
			"name":      body.Name,
			"namespace": body.Namespace,
			"annotations": map[string]interface{}{
				"console.created-by": "gpu-scheduler-console",
			},
		},
		"spec": map[string]interface{}{
			"schedulerName":     "volcano",
			"queue":             body.Queue,
			"minAvailable":      body.MinAvailable,
			"priorityClassName": body.PriorityCls,
			"tasks": []interface{}{map[string]interface{}{
				"name":     "worker",
				"replicas": body.Replicas,
				"template": map[string]interface{}{
					"metadata": podMeta,
					"spec": map[string]interface{}{
						"restartPolicy": "OnFailure",
						"nodeSelector":  nodeSelector,
						"containers": []interface{}{map[string]interface{}{
							"name":    "worker",
							"image":   body.Image,
							"command": []interface{}{"sh", "-c", "echo " + body.Name + " running; sleep 86400"},
							"resources": map[string]interface{}{
								"limits": map[string]interface{}{
									"cpu":       body.CPU,
									"memory":    body.Memory,
									gpuResource: fmt.Sprintf("%d", body.GPUPerPod),
								},
							},
						}},
					},
				},
			}},
		},
	}
	_, err = a.cluster.dyn.Resource(gvrVcJob).Namespace(body.Namespace).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "作业已存在"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	a.events.add(Event{Time: time.Now(), Level: "info", Kind: "action", Subject: body.Name,
		Message: fmt.Sprintf("提交作业 <b>%s</b>：队列 %s，%d Pod × %d 卡（minAvailable=%d，%s）",
			body.Name, body.Queue, body.Replicas, body.GPUPerPod, body.MinAvailable, body.PriorityCls),
		Meta: "操作来源：控制台；作业由 Volcano 下一轮 session 调度", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "name": body.Name, "namespace": body.Namespace})
}

func (a *App) handleMeta(w http.ResponseWriter, r *http.Request) {
	s, _, errMsg := a.current()
	out := map[string]interface{}{"error": errMsg, "problems": []string{}}
	if s != nil {
		out["problems"] = s.Problems
		out["workloads"] = len(s.Workloads)
		out["workloadApiVersion"] = s.WorkloadAPIVer
		out["gpuResource"] = gpuResource
		out["queueStates"] = []string{"Open", "Closed", "Closing"}
		var labels []string
		for _, n := range s.Nodes {
			labels = append(labels, fmt.Sprintf("%s zone=%s net=%s revocable=%s", n.Name, n.Zone, n.Network, n.RevocableZone))
		}
		sort.Strings(labels)
		out["nodes"] = labels
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

var metav1ListAll = metav1.ListOptions{}
