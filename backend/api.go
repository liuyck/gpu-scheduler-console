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
	"k8s.io/apimachinery/pkg/api/resource"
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
	// audit 是「操作记录」：人点了什么。它**不**进 events，避免和调度事件重复
	// （一次冻结会同时被动作和快照 diff 各记一条，页面看着像点了两下）。
	audit *auditLog

	// docsRoot 是 README.md 与 docs/ 所在的仓库根目录（-docs 指定）。
	// 807 上至少能点开文档，评审不用再看 404。
	docsRoot string

	mu      sync.RWMutex
	snap    *snapshot
	reasons map[string]reasonResult
	lastErr string

	// kick 让写接口能在提交/冻结/置顶之后立刻触发一次重扫，而不是等下一个 tick。
	// 不这么做的话，最坏要等「快照间隔 + 页面轮询间隔」才在页面上看见新任务（实测可达 5 秒），
	// 用户会以为页面没刷新、直接手动 reload。
	kick chan struct{}

	// refreshMu 把重扫串行化：后台 tick、kick、写接口里的同步重扫会撞在一起，
	// 而 diff 是「跟上一次快照比」，并发跑会把同一个变化记成两条事件。
	refreshMu sync.Mutex

	// startedAt 是进程启动时刻。diff 用它区分「存量作业的第一次观测」与「起来之后新建的作业」：
	// 前者不该补记历史（重启一次就刷一屏旧事件），后者必须记——否则 Inqueue→Running 在两次
	// 快照之间就走完的短作业会一条事件都没有。
	startedAt time.Time
}

func newApp(c *cluster) *App {
	return &App{
		cluster: c, events: newEventStore(), audit: newAuditLog(""),
		reasons: map[string]reasonResult{}, docsRoot: ".",
		kick: make(chan struct{}, 1), startedAt: time.Now(),
	}
}

// kickSnapshot 请求后台立刻重扫一次。已有排队的请求就合并，不堆积。
func (a *App) kickSnapshot() {
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// handleAudit 操作记录页的数据源。和 /api/events 分开：这里只回答「谁干了什么」。
func (a *App) handleAudit(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= auditRingCap {
			limit = n
		}
	}
	entries := a.audit.list(limit)
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":      true,
		"entries": entries,
		"path":    a.audit.path,
		"total":   len(entries),
	})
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
		case <-a.kick:
			a.refresh(ctx)
		}
	}
}

func (a *App) refresh(ctx context.Context) {
	a.refreshMu.Lock()
	defer a.refreshMu.Unlock()

	s, err := a.cluster.snapshot(ctx)
	if err != nil {
		a.mu.Lock()
		a.lastErr = err.Error()
		a.mu.Unlock()
		log.Printf("snapshot: %v", err)
		return
	}
	reasons := reasonsOf(s)
	a.mu.Lock()
	a.snap = s
	a.reasons = reasons
	a.lastErr = ""
	a.mu.Unlock()
	a.diff(s)
	a.ingestKubeEvents(ctx)
}

// reasonsOf 是「这个作业为什么没跑起来」的**唯一**判定入口。
//
// 任务行、任务详情、调度事件三处都必须用它返回的结论，不允许任何一处再自己判一遍。
// dt2 那次误报就是两份判定分叉的结果：reason.go 已经正确说「被抢占」，调度事件那一段
// 却只看 Pod 数自己判成「gang 无法满足」，同一条时间线上前后两条事件互相打架。
func reasonsOf(s *snapshot) map[string]reasonResult {
	out := make(map[string]reasonResult, len(s.Jobs))
	for _, j := range s.Jobs {
		out[j.Namespace+"/"+j.Name] = explain(j, s)
	}
	return out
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
	// Annotations 透传 Job 上的注解：落点意图（console.zone-preference /
	// console.network-preference / console.zone-hard）就记在这里，
	// 页面要显示「这个作业当初要的是软偏好还是硬约束」，只能从这里取。
	Annotations map[string]string `json:"annotations"`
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
	Annotations   map[string]string `json:"annotations"`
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
		// default 是 Volcano 的兜底队列：准入改由 Kueue 之后它不再承载任何部门配额
		// （没有 ClusterQueue 与之对应，形不成准入语义），继续展示只会让人以为还有第五个可分配的池子，
		// 所以和 root 一样不进队列视图。
		if q.Name == "default" {
			continue
		}
		v := apiQueue{
			Name: q.Name, Dept: q.Dept, Capability: q.Capability,
			Used: q.Allocated, Deserved: q.Deserved, Pending: q.Pending, Running: q.Running,
			Inqueue: q.Inqueue, State: q.State, Reclaimable: q.Reclaimable, Weight: q.Weight,
		}
		v.Role = "dept"
		if v.Dept == "" {
			v.Dept = "部门队列"
		}
		// borrowed/lendable 的基数必须和页面上的「已用」一致，否则会出现
		// 「已用 2、上限 4、借用 6」这种自相矛盾的一行（Kueue 的 borrowed 是预留口径，
		// 已准入但 Pod 还卡在 gang 的作业也在里面；页面画的是真实占卡）。
		// 所以只用「实际占卡 - 配额」：超额部分才是斜纹借用，和原型页面的语义一致。
		if q.Capability > 0 && q.Allocated > q.Capability {
			v.Borrowed = q.Allocated - q.Capability
		}
		if q.Capability > q.Allocated {
			v.Lendable = q.Capability - q.Allocated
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
		// 已驱逐（暂停）必须盖过 Pending/Preempted：它不在队列里等，而是在等人工恢复。
		if j.Paused {
			state = "已驱逐"
		} else if j.Suspended && state != "Preempted" {
			// Job 还挂着 suspend 时 Pod 一个都没被创建，显示成 Pending 会让人以为
			// 「Pod 已经起来了、在等节点或等卡」。真实含义是「还没被 Kueue 准入」，
			// 所以单独给一态；已被抢占的作业保留 Preempted，别把这个信息冲掉。
			state = "待准入"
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
		// 生效优先级：Kueue Workload 上的 spec.priority 才是准入与抢占真正比较的值。
		// 没有 Workload（或还没算出来）时退回 PriorityClass 的值，再退回 PodGroup.spec.priority。
		// 只看 PodGroup 会出「置顶成功但页面没变」，只看 class 又会出「置顶后 Kueue 毫无反应」。
		prio := j.Priority
		if v, ok := s.PriorityClasses[j.PriorityCls]; ok && j.PriorityCls != "" {
			prio = v
		}
		if j.WorkloadPriority != 0 {
			prio = j.WorkloadPriority
		}
		out = append(out, apiJob{
			Name: j.Name, Namespace: j.Namespace, Queue: j.Queue, Kind: j.Kind, Orphan: j.Orphan,
			PodGroup:  j.PodGroup,
			GPUPerPod: gpuPerPod, Replicas: j.Replicas, MinMember: minMember,
			GPURequired: minMember * gpuPerPod, GPUTotal: gpuTotal,
			Priority: prio, PriorityClass: j.PriorityCls,
			State: state, Nodes: j.NodeNames, Pods: j.Pods, Running: j.Running, Pending: pending,
			CreatedAt: j.CreatedAt.Format("01-02 15:04"), CreatedISO: j.CreatedAt.Format(time.RFC3339),
			AgeSeconds: int64(time.Since(j.CreatedAt).Seconds()),
			Reason:     r.Detail, ReasonCode: r.Code, ReasonLabel: r.Label,
			Annotations: j.Annotations,
		})
	}
	// 任务列表按「生效优先级」从高到低排——这就是 Kueue 看准入顺序的口径，
	// 页面顺序必须和调度器的判断一致，否则用户会问「为什么它在上面却没跑」。
	// 优先级相同时：还没结束的（在跑/排队）先于已结束的，再按创建时间新的在上。
	sort.SliceStable(out, func(i, k int) bool {
		if out[i].Priority != out[k].Priority {
			return out[i].Priority > out[k].Priority
		}
		doneI, doneK := jobFinished(out[i].State), jobFinished(out[k].State)
		if doneI != doneK {
			return !doneI
		}
		return out[i].CreatedISO > out[k].CreatedISO
	})
	return out
}

// jobFinished 判断任务是否已经结束（完成 / 失败）。排序时用它把"还在排队/在跑"的顶到前面。
func jobFinished(state string) bool {
	switch state {
	case "Complete", "Completed", "Succeeded", "Failed":
		return true
	}
	return false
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

// allocAnnotationKey 是 fake-gpu 代理（DaemonSet）写回节点的注解：
// {"<ns>/<pod>": ["fake-gpu-03","fake-gpu-05"]}，数据来自 kubelet 的 PodResources API。
// 它不参与调度，只用来把「卡位图」画准——谁占的是第几张卡，不再靠猜。
const allocAnnotationKey = "gpu-pool.fake/alloc"

// parseAllocAnnotation 把节点注解解析成「卡位序号 → Pod」。
// 解析失败一律返回空 map：注解是展示用的旁证，坏了不能影响页面主数据。
func parseAllocAnnotation(raw string) map[int]string {
	out := map[int]string{}
	if raw == "" {
		return out
	}
	var m map[string][]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return out
	}
	for pod, ids := range m {
		for _, id := range ids {
			// deviceID 形如 fake-gpu-03，取尾号当卡位（0 基）
			i := strings.LastIndexByte(id, '-')
			if i < 0 || i == len(id)-1 {
				continue
			}
			n, err := strconv.Atoi(id[i+1:])
			if err != nil {
				continue
			}
			out[n] = pod
		}
	}
	return out
}

// 卡位只有两种状态：被某 Pod 占着（used）、没被占（free）。
// 早期还画过「故障卡」（读节点注解 gpu-pool.fake/unhealthy 后把那一格标红），已取消：
// 假集群里 devicePlugin 从没真把卡报成 Unhealthy（volcano 照常往上分 Pod），
// 红格既不改调度结果，又会让「N/8 卡已分配」把红格上的 Pod 漏数，纯属误导。

func (a *App) nodeViews(s *snapshot) []apiNode {
	var out []apiNode
	for _, n := range s.Nodes {
		v := apiNode{
			Name: n.Name, GPU: n.GPU, Used: n.UsedGPU, Free: n.freeGPU(), Zone: n.Zone,
			Network: n.Network, Ready: n.Ready, Unschedulable: n.Unschedulable,
			RevocableZone: n.RevocableZone, Taints: n.Taints, Labels: n.Labels,
			Annotations: n.Annotations,
		}
		// 卡位分配：
		//   1) 节点注解里带着 kubelet 认账的真实 deviceID → 按 deviceID 落位（可能不连续，
		//      这正是真实集群的样子：逻辑卡位 ≠ 物理 index）；
		//   2) 注解缺失或某个 Pod 还没进账（agent 5s 一轮，存在秒级滞后）→ 退回按 Pod
		//      请求数顺序占位，保证页面不出现「明明有 Pod 在跑、卡位却全空」。
		alloc := parseAllocAnnotation(n.Annotations[allocAnnotationKey])
		total := int(n.GPU)
		used := make([]string, total)
		covered := make(map[string]bool, len(alloc))
		for idx, pod := range alloc {
			if idx < 0 || idx >= total {
				continue
			}
			used[idx] = pod
			covered[pod] = true
		}
		for _, p := range s.Pods {
			if p.Node != n.Name || p.GPU <= 0 {
				continue
			}
			key := p.Namespace + "/" + p.Name
			if covered[key] {
				continue
			}
			placed := int64(0)
			for idx := 0; idx < total && placed < p.GPU; idx++ {
				if used[idx] != "" {
					continue
				}
				used[idx] = key
				placed++
			}
			covered[key] = true
		}
		for idx := 0; idx < total; idx++ {
			sl := apiSlot{Index: idx + 1, State: "free"}
			if used[idx] != "" {
				sl.State, sl.Pod = "used", used[idx]
			}
			v.Slots = append(v.Slots, sl)
		}
		// 空闲数按「画出来的空位」算，和卡位图保持一致：图上几格是空的，这里就写几。
		free := int64(0)
		for _, sl := range v.Slots {
			if sl.State == "free" {
				free++
			}
		}
		v.Free = free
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
		// 第三轮 D9：队列 allocated 与 Pod 快照来自同一次采集，但两次轮询之间会出现
		// 「KPI 18 / 队列合计 17」的瞬时差异。把快照采集时间显式给前端，用户看到的就是
		// 「这是某一刻的一致读数」，而不是「数字在跳」。
		SnapshotAt    string `json:"snapshotAt"`
		CapabilitySum int64  `json:"capabilitySum"`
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
	// 只统计 Ready 节点：换主机名/重装之后遗留的 NotReady 旧节点对象仍然带着 capacity，
	// 把它们的卡算进总量会让 KPI 凭空翻倍（3×8 卡的集群显示 48 张）。
	for _, n := range s.Nodes {
		if !n.Ready {
			continue
		}
		t.Nodes++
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
		t.Borrowed += q.Borrowed
		t.Lendable += q.Lendable
		t.CapabilitySum += q.Capability
	}
	t.SnapshotAt = s.At.Format(time.RFC3339)

	warnings := append([]string{}, s.Problems...)

	// 第三轮报告漏掉但更要紧的一条：`Σcapability > 集群总卡数` 会让所有队列的份额失真，
	// 而界面上毫无提示（测试时建了一个 dept-e cap=8，Σcapability 变成 30 > 24 卡，之后所有借用/配额读数都不可信）。
	if t.CapabilitySum > t.GPU && t.GPU > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"队列配额之和 %d 张 > 集群总卡数 %d 张：份额（deserved）会被按比例压缩，借用/配额读数不再代表真实余量",
			t.CapabilitySum, t.GPU))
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
			// 第三轮 D8：Workload 的 8 卡是 Kueue 准入时的**配额预留**，和节点侧「已用」不是同一个东西，
			// 界面上必须分开叫，否则「Workload 8 卡 / KPI 0」看起来像数字打架。
			"gpuNote":   "Kueue 准入预留（QuotaReserved），不是节点实占",
			"ownerKind": w.OwnerKind, "ownerName": w.OwnerName,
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
		// 作业对象只有 batch/v1 Job（vcjob 已停用，采集侧也删了），所以不再有 vcjob 分支。
		if j.Kind == "Job" {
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

// 置顶：把作业的优先级提到最高，语义上等价于业务里的「插队」。
//
// 这套架构里优先级要落两层，少一层就会「点了没反应」（实测复现过）：
//
//	Kueue  Workload.spec.priority  ← 真正决定准入顺序与抢占谁的是它；
//	                                 改 Job 的 priorityClassName 不会回写已存在的 Workload
//	Volcano PodGroup.spec.priorityClassName ← 落地层（Volcano 自己的 gang 排序），只有 class 没有数值
//
// Job 的 Pod 模板不再参与：batch/v1 的 spec.template 不可变，服务端会拒绝，
// 而且它只影响「以后新建的 Pod/Workload」。新建作业的模板优先级在提交时就写好了。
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
		// Mode=top 是「置顶」：不指定固定档位，而是取**全集群所有任务里最大的优先级 + 1**。
		// 固定写 100000 太粗暴——一次置顶就把后面的所有置顶都压死，也没法表示
		// 「A 置顶、B 后来居上」这种先后关系。
		Mode string `json:"mode"`
	}{}
	// 只有真正解出字段时才套默认值：早期版本把默认值写在结构体初始化里，
	// 客户端显式传 "priorityClass": "" 会把默认值覆盖成空串，事件里就出现
	// 「优先级提升到 」（后面空白）这种半句话。
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体必须是 JSON"})
		return
	}
	if body.Mode == "" && body.PriorityClass == "" && body.Priority == 0 {
		body.Mode = "top"
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	topBase := int64(-1) // 计算 max+1 时的基准（-1 表示这次没走 top 模式）
	if body.Mode == "top" {
		// 基准取「全集群所有 Workload 的优先级最大值」，不限队列、也不排除正在被改的这个作业：
		// max 里排除它自己，重复置顶同一个作业就会原地不动（看起来像没生效）。
		// 必须**实时读**而不是用快照：快照 2 秒一刷，连点两次置顶会读到同一个旧 max。
		maxP, err := a.maxWorkloadPriority(ctx)
		if err != nil {
			// 读不到就退回快照口径，至少不会卡住整个操作
			maxP = int64(0)
			for _, wl := range s.Workloads {
				if wl.Priority > maxP {
					maxP = wl.Priority
				}
			}
		}
		topBase = maxP
		body.Priority = maxP + 1
		// 置顶只写 Workload 的数字优先级，**不动 PodGroup 的 class**。
		// 原因：PodGroup 只认 priorityClassName，而 PriorityClass 的 value 是**不可变**的
		// （实测 "value: Forbidden: may not be changed in an update"），
		// 想用一个随 max 变化的 gpu-top 承载这个数字根本改不动；给每次置顶新建一个
		// gpu-top-N 又会攒一堆垃圾 class。准入是 Kueue 说了算，PodGroup 这层不参与。
	}

	// 优先级必须以 **PriorityClass 的值** 为准，不能给 priority 填一个写死的默认值。
	// 早前这里是「body.Priority == 0 就填 100000」，后果是降级请求（只传 gpu-normal）把 PodGroup
	// 又打回 100000，界面上写着「已改回 gpu-normal」，实际生效的还是最高优先级——不可逆。
	if body.Mode != "top" && body.PriorityClass != "" {
		v, err := a.priorityClassValue(ctx, body.PriorityClass)
		if err != nil {
			if apierrors.IsNotFound(err) {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": fmt.Sprintf("PriorityClass %q 不存在；可用的有 gpu-urgent(100000) / gpu-high(1000) / gpu-normal(500) / gpu-low(100)", body.PriorityClass),
				})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		body.Priority = v
	}

	var actions []string
	var notFound, failed []string
	pending := ""
	// 第一层（最关键）：Kueue Workload.spec.priority。
	// 只改 PodGroup 不会生效——实测把 PodGroup.spec.priority 打到 100000，
	// Workload 仍是 0，Kueue 照旧按 FIFO 排、也不触发抢占，页面上看起来就是「置顶无效」。
	// spec.priority 在 Kueue 侧是可变的，所以这里直接 patch（含排队与运行中的 Workload：
	// 提高排队作业的优先级会让 Kueue 去抢占同队列的低优先级作业）。
	wlPatched := 0
	for _, wl := range s.Workloads {
		if wl.Namespace != ns || wl.OwnerName != name {
			continue
		}
		_, err := a.cluster.dyn.Resource(gvrWorkloadCandidates[0]).Namespace(ns).Patch(ctx, wl.Name,
			types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"priority":%d}}`, body.Priority)),
			metav1.PatchOptions{})
		switch {
		case err == nil:
			actions = append(actions, fmt.Sprintf("workload/%s.spec.priority=%d", wl.Name, body.Priority))
			wlPatched++
		case apierrors.IsNotFound(err):
			notFound = append(notFound, "workload/"+wl.Name)
		default:
			failed = append(failed, "workload/"+wl.Name+": "+err.Error())
		}
	}
	if wlPatched == 0 {
		pending = "该作业还没有 Workload（由 Kueue 控制器创建），优先级先记在事件的诊断里，Workload 出现后需要再点一次"
	}

	// 第二层：Job 的 Pod 模板 **不动**。batch/v1 的 spec.template 是 immutable 字段，
	// 实测 `kubectl patch job ... priorityClassName` 服务端直接回 "field is immutable"，
	// 改了也只会得到一条错误、且不会影响已存在的 Pod 与 Workload。
	// 优先级进模板这件事放在提交时做（handleSubmitJob 写 priorityClassName），
	// 已存在的作业只靠上面的 Workload.spec.priority 生效。

	if job.Kind == "VolcanoJob" && body.PriorityClass != "" {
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

	pending = ""
	if job.PodGroup != "" {
		// Volcano PodGroup 的 spec 只有 minMember / minResources / minTaskMember /
		// networkTopology / priorityClassName / queue —— **没有 priority 字段**
		// （查 CRD 确认过；往里写 spec.priority 只会得到 "unknown field" 警告，
		// 字段被静默丢弃，读回永远是空，这也是早前「改了 PodGroup 却没反应」的一部分原因）。
		// 所以这一层只写 priorityClassName，数值优先级由它引用的 PriorityClass 决定。
		if body.PriorityClass == "" {
			if body.Mode == "top" {
				pending = "置顶只改 Kueue 的 Workload 优先级；PodGroup 的 class 保持原样（PriorityClass 的 value 不可变，改不了成动态数字）"
			} else {
				pending = "PodGroup 只认 priorityClassName，本次只传了数值优先级，PodGroup 这层没动"
			}
		} else {
			_, err := a.cluster.dyn.Resource(gvrPodGroup).Namespace(ns).Patch(ctx, job.PodGroup,
				types.MergePatchType,
				[]byte(fmt.Sprintf(`{"spec":{"priorityClassName":%q}}`, body.PriorityClass)),
				metav1.PatchOptions{})
			switch {
			case err == nil:
				actions = append(actions, "podgroup/"+job.PodGroup+".spec.priorityClassName="+body.PriorityClass)
			case apierrors.IsNotFound(err):
				notFound = append(notFound, "podgroup")
			default:
				failed = append(failed, "podgroup: "+err.Error())
			}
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

	msg := fmt.Sprintf("<b>%s</b> 优先级改为 %s（%d）", name, body.PriorityClass, body.Priority)
	if body.Mode == "top" {
		// 置顶不是"改成一个固定大数"，是"比所有人高一点点"：把基准写清楚，
		// 否则用户看到 1000 / 1001 这种数字会以为坏了。
		msg = fmt.Sprintf("<b>%s</b> 置顶：优先级取全集群最高（%d）+ 1 = <b>%d</b>", name, topBase, body.Priority)
	}
	if body.PriorityClass == "" {
		msg = fmt.Sprintf("<b>%s</b> 优先级改为 %d", name, body.Priority)
	}
	if pending != "" {
		msg += "；" + pending
	}

	// 第三轮 TC-08：置顶被当成「点一下就会抢占」。置顶只改变**排队顺序与抢占资格**，
	// 不会凭空变出卡。所以响应里必须给出「缺口 / 可抢占受害者」，否则用户看到的就是「点了没反应」。
	diag := map[string]interface{}{}
	gpuPerPod := job.GPUPerPod
	if gpuPerPod <= 0 {
		gpuPerPod = 1
	}
	minMember := job.MinMember
	if minMember <= 0 {
		minMember = job.Replicas
	}
	need := minMember * gpuPerPod
	runningCards := job.Running * gpuPerPod
	free := s.freeGPU()
	gap := need - runningCards - free
	victims := preemptCandidates(s, job)
	diag["required"] = need
	diag["runningCards"] = runningCards
	diag["freeCards"] = free
	diag["gapCards"] = gap
	diag["preemptableVictims"] = victims
	if body.Mode == "top" {
		diag["mode"] = "top"
		diag["priorityBase"] = topBase
		diag["priority"] = body.Priority
		diag["priorityClass"] = body.PriorityClass
	}
	switch {
	case job.Running >= minMember && minMember > 0:
		diag["effect"] = "作业已在运行，置顶只影响后续同队列作业的排队顺序（已经在跑的 Pod 不会因为改优先级被踢）"
	case gap <= 0:
		diag["effect"] = "缺口为 0，下一轮调度即可放置；置顶只影响它与其他排队作业的先后"
	case len(victims) == 0:
		diag["effect"] = fmt.Sprintf("仍缺 %d 张卡，且当前没有可抢占的受害者：置顶不会让它跑起来，需要等资源或降低整组需求", gap)
	default:
		// 抢占现在由 Kueue 判（ClusterQueue.preemption.withinClusterQueue=LowerPriority）：
		// 提高本作业的 Workload 优先级后，Kueue 会去驱逐同队列里优先级更低、卡够用的那些 Workload。
		// 跨队列要走 reclaim（份额不足时），机制不同，得分开说。
		var sameCards, otherCards int64
		var same, other []victimInfo
		for _, v := range victims {
			if v.Queue == job.Queue {
				sameCards += v.Cards
				same = append(same, v)
			} else {
				otherCards += v.Cards
				other = append(other, v)
			}
		}
		diag["preemptableCards"] = sameCards
		diag["reclaimableCards"] = otherCards
		diag["preemptableVictims"] = same
		diag["reclaimableVictims"] = other
		switch {
		case sameCards >= gap:
			diag["effect"] = fmt.Sprintf("仍缺 %d 张卡，同队列可被 Kueue 抢占 %d 张（%s）：下一轮准入会把它们驱逐、腾出配额给本作业",
				gap, sameCards, strings.Join(victimNames(same), ", "))
		case sameCards+otherCards >= gap:
			diag["effect"] = fmt.Sprintf("仍缺 %d 张卡：同队列只能抢 %d 张，还需跨队列回收 %d 张（%s）；跨队列要走 reclaim，份额不足时才会发生",
				gap, sameCards, gap-sameCards, strings.Join(victimNames(other), ", "))
		default:
			diag["effect"] = fmt.Sprintf("仍缺 %d 张卡，全部低优先级运行作业合计 %d 张、仍不够（同队列 %d + 跨队列 %d）：置顶不会让它整组起来，只能等资源释放或降低整组需求",
				gap, sameCards+otherCards, sameCards, otherCards)
		}
	}
	msg += "；" + fmt.Sprint(diag["effect"])

	// 置顶是「人做的事」，进操作记录；集群随后会自己产生调度事件（驱逐/准入），
	// 那些才是时间线上的事实，两者不再混在一处。
	a.audit.add(AuditEntry{Action: "priority", Target: "job/" + ns + "/" + name, Result: "ok",
		Detail: msg, Note: "写 Kueue Workload.spec.priority（+PodGroup class）；applied=" + strings.Join(actions, ", ")})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "applied": actions, "note": pending, "diagnosis": diag})
}

// victimInfo 描述一个「可被抢占的受害者」。
type victimInfo struct {
	Job      string
	Queue    string
	Priority int64
	Cards    int64
}

// preemptCandidates 列出潜在受害者：运行中、优先级低于当前作业的任务，按优先级升序（先抢最低的）。
// 这只是「可能被抢」的候选集合，Volcano 实际是否驱逐还要看 proportion 的份额判断。
func preemptCandidates(s *snapshot, job jobInfo) []victimInfo {
	var out []victimInfo
	gpuPerPod := func(j jobInfo) int64 {
		if j.GPUPerPod > 0 {
			return j.GPUPerPod
		}
		return 1
	}
	for _, j := range s.Jobs {
		if j.Name == job.Name || j.Namespace != job.Namespace {
			continue
		}
		if j.Phase != "Running" || j.Running == 0 {
			continue
		}
		if j.Priority >= job.Priority && job.Priority > 0 {
			continue
		}
		out = append(out, victimInfo{Job: j.Name, Queue: j.Queue, Priority: j.Priority, Cards: j.Running * gpuPerPod(j)})
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Priority < out[k].Priority })
	return out
}

func victimNames(v []victimInfo) []string {
	out := make([]string, 0, len(v))
	for _, x := range v {
		out = append(out, fmt.Sprintf("%s(%d 卡, prio=%d)", x.Job, x.Cards, x.Priority))
	}
	return out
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

	// batch Job 必须先「挂起来」再删 Pod：它的 restartPolicy 由 Job 控制器管，
	// 直接删 Pod 会被立刻重建，等于什么都没发生（释放不了配额，页面上反而是 Pod 名在换）。
	// suspend=true 会让控制器停手，Kueue 也随之把 Workload 从准入里退出来，配额才算真的还回去。
	if job.Kind == "Job" {
		if _, err := a.cluster.dyn.Resource(gvrBatchJob).Namespace(ns).Patch(ctx, name, types.MergePatchType,
			[]byte(`{"spec":{"suspend":true}}`), metav1.PatchOptions{}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "挂起 Job 失败: " + err.Error()})
			return
		}
	}

	// 只挂 suspend 是不够的：Kueue 会把被驱逐的 Workload 标成 Requeued 重新排队，
	// 队列配额一空出来立刻再准入、Pod 被重建——用户看到的就是「刚驱逐又占回去」。
	// 所以必须先把 Workload 停用（spec.active=false）：Kueue 的语义是「永不准入，并驱逐在跑的」。
	paused := 0
	for _, wl := range s.Workloads {
		if wl.Namespace != ns || wl.OwnerName != name {
			continue
		}
		if _, err := a.cluster.dyn.Resource(gvrWorkloadCandidates[0]).Namespace(ns).Patch(ctx, wl.Name,
			types.MergePatchType, []byte(`{"spec":{"active":false}}`), metav1.PatchOptions{}); err == nil {
			paused++
		}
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
	a.audit.add(AuditEntry{Action: "evict", Target: "job/" + ns + "/" + name, Result: "ok",
		Detail: fmt.Sprintf("%s（%s）被手动驱逐，删除 %d 个 Pod", name, job.Kind, deleted),
		Note: fmt.Sprintf("batch Job 已置 suspend、%d 个 Workload 已停用（active=false）："+
			"配额随 Workload 退出准入一并释放，且不会再被自动准入；恢复要手动点「恢复」", paused)})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "deleted": deleted, "pausedWorkloads": paused})
}

// handleResume 是手动驱逐的反向操作：把被停用的 Workload 重新启用、解除 Job 挂起。
// 恢复 ≠ 立刻开跑：作业回到准入队列尾部，能不能落地仍由 Kueue 按配额决定。
func (a *App) handleResume(w http.ResponseWriter, r *http.Request) {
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

	// 先启用 Workload，再放开 Job：反过来的话 Job 会先被准入、Pod 起来又因 Workload 停用被驱逐，
	// 事件流里会多出一轮无意义的「占用 → 释放」。
	resumed := 0
	for _, wl := range s.Workloads {
		if wl.Namespace != ns || wl.OwnerName != name {
			continue
		}
		if _, err := a.cluster.dyn.Resource(gvrWorkloadCandidates[0]).Namespace(ns).Patch(ctx, wl.Name,
			types.MergePatchType, []byte(`{"spec":{"active":true}}`), metav1.PatchOptions{}); err == nil {
			resumed++
		}
	}
	if job.Kind == "Job" {
		if _, err := a.cluster.dyn.Resource(gvrBatchJob).Namespace(ns).Patch(ctx, name, types.MergePatchType,
			[]byte(`{"spec":{"suspend":false}}`), metav1.PatchOptions{}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "解除挂起失败: " + err.Error()})
			return
		}
	}
	if resumed == 0 && job.Kind == "Job" {
		writeJSON(w, http.StatusConflict, map[string]interface{}{
			"ok": false, "error": "该作业还没有 Workload（Kueue 尚未创建），无法恢复；稍等几秒再试",
		})
		return
	}
	a.audit.add(AuditEntry{Action: "resume", Target: "job/" + ns + "/" + name, Result: "ok",
		Detail: fmt.Sprintf("%s 恢复调度，重新启用 %d 个 Workload", name, resumed),
		Note:   "作业已回到准入队列，能否落地由 Kueue 按配额决定"})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "resumedWorkloads": resumed})
}

// liveQueue 直接向 apiserver 读一个队列，不走 2 秒快照缓存。
// 写操作（冻结、改配额、提交作业）必须用实时值判定，否则刚建的队列会被报成 404，
// 刚解冻的队列还会被判成「冻结中」。
// liveQueue 读队列本体=Kueue ClusterQueue（冻结、配额、部门都在它身上）。
// Volcano 影子队列只在存在时补充 weight/reclaimable 两个调度层参数。
func (a *App) liveQueue(ctx context.Context, name string) (queueInfo, error) {
	cqObjName := name
	if !strings.HasPrefix(cqObjName, "cq-") {
		cqObjName = cqName(name)
	}
	item, err := a.cluster.dyn.Resource(gvrClusterQueue).Get(ctx, cqObjName, metav1.GetOptions{})
	if err != nil {
		return queueInfo{}, err
	}
	cq := parseClusterQueue(item)
	q := queueInfo{
		Name: cq.Display, Dept: cq.Dept, Capability: cq.Nominal, Allocated: cq.Usage,
		QuotaReserved: cq.Reserved, QuotaBorrowed: cq.Borrowed,
		Admitted: cq.Admitted, AdmitPending: cq.Pending,
		State: "Open", Weight: 1, Reclaimable: true,
	}
	if cq.StopPolicy == "Hold" {
		q.State = "Closed"
	}
	if sh, err := a.cluster.dyn.Resource(gvrQueue).Get(ctx, q.Name, metav1.GetOptions{}); err == nil {
		p := parseQueue(sh)
		q.Weight = p.Weight
		q.Reclaimable = p.Reclaimable
		q.Shadow = true
	}
	return q, nil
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
	// 冻结只写一处：Kueue 的 ClusterQueue.spec.stopPolicy=Hold 会停止给新作业发配额。
	// 这是唯一的开关——之前还顺手把 Volcano 的 status.state 写成 Closed，结果两把锁不同步时
	// 页面显示冻结、Kueue 照样发配额（或反过来），现在明确以 CQ 为准。
	stopPolicy := "None"
	if state != "Open" {
		stopPolicy = "Hold"
	}
	if _, err := a.cluster.dyn.Resource(gvrClusterQueue).Patch(ctx, cqName(name), types.MergePatchType,
		[]byte(fmt.Sprintf(`{"spec":{"stopPolicy":%q}}`, stopPolicy)), metav1.PatchOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("clusterqueue %q not found", cqName(name))})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "写入 Kueue stopPolicy 失败: " + err.Error()})
		return
	}
	// 解冻时顺手把影子队列上历史遗留的 Closed 抹平（旧版本双写留下的），否则调度器日志会一直抱怨。
	if state == "Open" {
		_, _ = a.cluster.dyn.Resource(gvrQueue).Patch(ctx, name, types.MergePatchType,
			[]byte(`{"status":{"state":"Open"}}`), metav1.PatchOptions{}, "status")
	}
	msg := fmt.Sprintf("队列 %s 状态 Open → %s（冻结：Kueue %s 停止发放配额，新作业挂在准入前、不会创建 Pod；已运行的 Pod 不受影响）",
		name, state, cqName(name))
	if state == "Open" {
		msg = fmt.Sprintf("队列 %s 解冻（Kueue stopPolicy 恢复 None），恢复接收新作业", name)
	}
	action := "freeze"
	if state == "Open" {
		action = "unfreeze"
	}
	a.audit.add(AuditEntry{Action: action, Target: "queue/" + name, Result: "ok",
		Detail: msg, Note: "目标：ClusterQueue." + cqName(name) + ".spec.stopPolicy"})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "state": state})
}

// 新建队列要同时写两个控制器：Kueue 决定「能不能进来」，Volcano 决定「进来后落在哪」。
//
//	Kueue:   ClusterQueue cq-<name>（nominalQuota = 配额，准入闸门）+ LocalQueue lq-<name>（命名空间入口）
//	Volcano: Queue <name>（只写 weight，reclaimable 恒 false，**不写 capability**）
//
// 只建 Volcano Queue 而不建 ClusterQueue，作业会因为找不到 LocalQueue 永远挂起；
// 只建 ClusterQueue 而没有 Volcano Queue，Pod 拿到配额后没有落地载体。两边是配套关系，不能只做一半。
// 为什么不写 capability：它只认本队列已分配、不理解 cohort 借用，写了会变成比准入更早的闸门，
// 把已准入的作业永久挡在 Inqueue（见 handleQueueCreate 实现处的注释）。
//
// 没有 spec.guarantee：配额只有一个数字（nominalQuota）。平台侧要有卡可用，靠的是
// ΣnominalQuota ≤ 集群总卡数 + Kueue 的 cohort 回收（四个 CQ 都在 gpu-cohort 里）。
// 回收只做一层：Volcano Queue 的 reclaimable 固定 false，避免按 Pod 抢、拆掉 gang 作业。
func (a *App) handleQueueCreate(w http.ResponseWriter, r *http.Request) {
	body := struct {
		Name        string `json:"name"`
		Dept        string `json:"dept"`
		Capability  int64  `json:"capability"`
		Weight      int64  `json:"weight"`
		Reclaimable *bool  `json:"reclaimable"`
		Namespace   string `json:"namespace"`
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
	if body.Weight <= 0 {
		body.Weight = 1
	}
	if body.Namespace == "" {
		body.Namespace = "gpu-pool"
	}
	obj := map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "Queue",
		"metadata": map[string]interface{}{
			"name":   body.Name,
			"labels": map[string]interface{}{"console.department": body.Name},
		},
		"spec": map[string]interface{}{
			"weight": body.Weight,
			// 落地层固定 reclaimable: false —— 跨队列回收只由 Kueue 做（InCohortReclamation），
			// Volcano 再抢一遍会把整组 gang 作业拆掉：at12 就因为被 Volcano `reclaim` 拿走 1 个 Pod，
			// minMember=8 的 gang 断裂、backoffLimit=0 让 Job 直接 Failed（详见 docs/10）。
			// 注意：这个字段与 Kueue 的 cohort 归属无关，借用/回收语义仍在 ClusterQueue 上。
			"reclaimable": false,
			// 故意不写 capability：Volcano 的队列额度是第二道闸门，会把 Kueue 放行（含 cohort 借用）
			// 的作业重新挡回去。配额只在 Kueue 的 nominalQuota 里表达，落地层不再设上限。
		},
	}
	meta := map[string]interface{}{"name": body.Name}
	if body.Dept != "" {
		// 中文不能做 label 值，部门名放 annotation（真实 apiserver 会直接拒绝非 ASCII label）。
		meta["annotations"] = map[string]interface{}{"console.department": body.Dept}
	}
	obj["metadata"] = meta

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	// 队列本体是 ClusterQueue：先建它，它才是「这个队列存在」的定义。
	// 已有同名 CQ 也算冲突，避免控制台「新建」把别人的配额悄悄改掉。
	if _, err := a.cluster.dyn.Resource(gvrClusterQueue).Get(ctx, cqName(body.Name), metav1.GetOptions{}); err == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("queue %q 已存在（%s）", body.Name, cqName(body.Name))})
		return
	}
	if err := a.ensureClusterQueue(ctx, body.Name, body.Dept, body.Capability); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "创建 ClusterQueue 失败: " + err.Error()})
		return
	}
	// 影子对象：只为让 PodGroup 的 queue 名有地方挂，不设任何配额；已存在就沿用。
	if _, err := a.cluster.dyn.Resource(gvrQueue).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		_ = a.cluster.dyn.Resource(gvrClusterQueue).Delete(ctx, cqName(body.Name), metav1.DeleteOptions{})
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "创建 Volcano 影子队列失败: " + err.Error()})
		return
	}
	if err := a.ensureLocalQueue(ctx, body.Namespace, body.Name); err != nil {
		_ = a.cluster.dyn.Resource(gvrQueue).Delete(ctx, body.Name, metav1.DeleteOptions{})
		_ = a.cluster.dyn.Resource(gvrClusterQueue).Delete(ctx, cqName(body.Name), metav1.DeleteOptions{})
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "创建 LocalQueue 失败: " + err.Error()})
		return
	}
	a.audit.add(AuditEntry{Action: "queue-create", Target: "queue/" + body.Name, Result: "ok",
		Detail: fmt.Sprintf("新建队列 %s：配额 %d 张（Kueue %s.nominalQuota 是唯一配额来源），Volcano Queue 只做落地影子、不设上限",
			body.Name, body.Capability, cqName(body.Name)),
		Note: fmt.Sprintf("队列本体 %s + 命名空间入口 %s/%s，影子对象 Volcano Queue %s", cqName(body.Name), body.Namespace, lqName(body.Name), body.Name)})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "name": body.Name,
		"clusterQueue": cqName(body.Name), "localQueue": lqName(body.Name)})
}

// ensureClusterQueue 建/改 Kueue 侧的配额对象。nominalQuota 就是「配额」本身。
//
// 队列**一律**进共享 cohort gpu-cohort：借用与回收的演示语义全部由 Kueue 承担
// （borrowWithinCohort / reclaimWithinCohort，以整组 Workload 为单位）。
// 这里刻意不看 Volcano 的 Queue.spec.reclaimable —— 那个字段只控制「落地层允许不允许被 Volcano 抢」，
// 本项目恒为 false。两者曾共用一个参数，结果改一次配额就把 CQ 从 cohort 里踢出去
// （cq-dept-b 变成 reclaimWithinCohort=Never、借不到也收不回），这正是要避免的串味。
//
// 必须同时覆盖 cpu / memory：Kueue 给 Pod 找 flavor 时要求「PodSet 请求的资源全部有归属」，
// 只写 nvidia.com/gpu 会得到 `resource memory unavailable in ClusterQueue`，作业永远进不来。
// cpu/memory 的额度不做精确治理，按每卡 4 核 / 16Gi 折算，够放行即可。
func (a *App) ensureClusterQueue(ctx context.Context, queue, dept string, quota int64) error {
	labels := map[string]interface{}{"console.department": queue}
	obj := map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ClusterQueue",
		"metadata": map[string]interface{}{
			"name":   cqName(queue),
			"labels": labels,
			"annotations": map[string]interface{}{
				"console.department": dept,
				"console.queue":      queue,
			},
		},
		"spec": map[string]interface{}{
			// 空 namespaceSelector 匹配所有命名空间；真正的入口隔离在 LocalQueue 上。
			"namespaceSelector": map[string]interface{}{},
			"queueingStrategy":  "BestEffortFIFO",
			"resourceGroups": []interface{}{map[string]interface{}{
				"coveredResources": []interface{}{gpuResource, "cpu", "memory"},
				"flavors": []interface{}{map[string]interface{}{
					"name": "gpu-flavor",
					"resources": []interface{}{
						map[string]interface{}{"name": gpuResource, "nominalQuota": fmt.Sprintf("%d", quota)},
						map[string]interface{}{"name": "cpu", "nominalQuota": fmt.Sprintf("%d", quota*4)},
						map[string]interface{}{"name": "memory", "nominalQuota": fmt.Sprintf("%dGi", quota*16)},
					},
				}},
			}},
		},
	}
	// 共享 cohort：空闲配额可被借走，需要时按优先级（整组）收回来。
	obj["spec"].(map[string]interface{})["cohortName"] = "gpu-cohort"
	obj["spec"].(map[string]interface{})["preemption"] = clusterQueuePreemption()
	_, err := a.cluster.dyn.Resource(gvrClusterQueue).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// 已存在就改成新配额：改配额与建队列走同一条路径，行为一致。
		patch := map[string]interface{}{"spec": map[string]interface{}{
			"resourceGroups": obj["spec"].(map[string]interface{})["resourceGroups"],
			"cohortName":     obj["spec"].(map[string]interface{})["cohortName"],
			"preemption":     obj["spec"].(map[string]interface{})["preemption"],
		}}
		b, _ := json.Marshal(patch)
		_, err = a.cluster.dyn.Resource(gvrClusterQueue).Patch(ctx, cqName(queue), types.MergePatchType, b, metav1.PatchOptions{})
	}
	return err
}

// clusterQueuePreemption 是控制台写 ClusterQueue.spec.preemption 的唯一来源。
//
// reclaimWithinCohort 必须是 Any，不能是 LowerPriority：集群里所有演示作业
// priority 都是 0（Job 不带 priorityClassName），LowerPriority 只能抢严格更低的
// 优先级，平级一个都抢不动——dept-c 提交 4 卡任务时，出借方 at12/at13 的占用
// 永远不会被回收，任务就一直 WaitingForQuota。
//
// 这段以前是内联在 ensureClusterQueue 里的字面量，且写成 LowerPriority；结果是
// "从控制台改一次配额"就会把 YAML 里建好的 Any 悄悄覆盖掉（cq-dept-c 就这么漂移的），
// 所以抽成函数，让建队列和改配额共用同一份取值，并在测试里钉住。
func clusterQueuePreemption() map[string]interface{} {
	return map[string]interface{}{
		"withinClusterQueue":  "LowerPriority",
		"reclaimWithinCohort": "Any",
		"borrowWithinCohort":  map[string]interface{}{"policy": "LowerPriority"},
	}
}

// ensureLocalQueue 建命名空间入口。作业靠 label kueue.x-k8s.io/queue-name 指到它。
func (a *App) ensureLocalQueue(ctx context.Context, namespace, queue string) error {
	obj := map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "LocalQueue",
		"metadata":   map[string]interface{}{"name": lqName(queue), "namespace": namespace},
		"spec":       map[string]interface{}{"clusterQueue": cqName(queue)},
	}
	_, err := a.cluster.dyn.Resource(gvrLocalQueue).Namespace(namespace).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// 改配额：配额住在 Kueue 的 nominalQuota 里，改它等价于重新划准入边界。
// Volcano 侧**不再同步 capability**——那一层如果也卡额度，Kueue 放行（特别是 cohort 借用）的作业
// 会被重新挡回去；这里顺手把历史遗留的 capability / guarantee 一起抹掉，避免旧清单继续当第二道闸门。
// 只认一个数字：改配额就是改配额。
func (a *App) handleQueueCapability(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body := struct {
		Capability *int64 `json:"capability"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Capability == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "需要 capability（正整数，单位：张卡）"})
		return
	}
	if *body.Capability <= 0 || *body.Capability > 1024 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "capability 必须是 1..1024 的整数"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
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
	// 先改准入层：配额收紧时，Kueue 会阻止新作业进来；已经在跑的不会被它赶走，这是预期行为。
	if err := a.ensureClusterQueue(ctx, name, cur.Dept, *body.Capability); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "更新 ClusterQueue 失败: " + err.Error()})
		return
	}
	// 同时清掉 Volcano 队列上残留的 capability / guarantee：旧版本把 capability 当配额写过，
	// 不清掉它就还是一道比 Kueue 更严的闸门（实测会让已准入的作业永远 Inqueue）。
	patch := map[string]interface{}{"spec": map[string]interface{}{
		"capability": nil,
		"guarantee":  nil,
	}}
	b, _ := json.Marshal(patch)
	if _, err := a.cluster.dyn.Resource(gvrQueue).Patch(ctx, name, types.MergePatchType, b, metav1.PatchOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("queue %q not found", name)})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	msg := fmt.Sprintf("队列 <b>%s</b> 配额已修改：%d → %d 张（只改 Kueue %s.nominalQuota，Volcano 侧不设上限）",
		name, cur.Capability, *body.Capability, cqName(name))
	a.audit.add(AuditEntry{Action: "quota", Target: "queue/" + name, Result: "ok",
		Detail: msg, Note: "准入边界立即生效（新作业进不来），已在跑的 Pod 不会被驱逐"})
	a.kickSnapshot()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true})
}

// scaledQuantity 把「单 Pod 请求」放大成「整组最小需求」，给 PodGroup.spec.minResources 用。
// 直接字符串相乘会算错单位（100m × 4 不是 400m 而是 0.4），所以走 Quantity。
func scaledQuantity(v string, n int64) (string, error) {
	q, err := resource.ParseQuantity(v)
	if err != nil {
		return "", err
	}
	q.Mul(n)
	return q.String(), nil
}

// 提交任务：从界面造负载。原型里有这个入口，而它恰好是演示 A/D/E/F 的前置条件
// （没有新作业就永远没有排队、借用、gang 待满足的现场）。
// priorityClassValue 把 PriorityClass 名字解成它真正生效的数值。
// 单独拎出来是为了能被测试直接盯住：置顶/降级必须都以这个值为准，
// 而不是像早前那样「没传 priority 就填 100000」（降级会被打回最高优先级）。
func (a *App) priorityClassValue(ctx context.Context, name string) (int64, error) {
	pc, err := a.cluster.cs.SchedulingV1().PriorityClasses().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return 0, err
	}
	return int64(pc.Value), nil
}

// maxWorkloadPriority 实时读全集群（所有 namespace、所有队列）Workload 的优先级最大值。
// 「置顶 = 最高 + 1」要的是当下的真实值，读快照会读到 2 秒前的旧数。
func (a *App) maxWorkloadPriority(ctx context.Context) (int64, error) {
	list, err := a.cluster.dyn.Resource(gvrWorkloadCandidates[0]).Namespace("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	maxP := int64(0)
	for _, item := range list.Items {
		if p := nestedInt64(item.Object, "spec", "priority"); p > maxP {
			maxP = p
		}
	}
	return maxP, nil
}

// priorityLabel 给事件文案用：没指定优先级时说清"不设优先级（FIFO）"，
// 而不是在句子里留一个空位。
func priorityLabel(cls string) string {
	if cls == "" {
		return "优先级未设（按 FIFO 排，不会抢占已在跑的作业）"
	}
	return "优先级 " + cls
}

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
		// 可用区/网络只是**软偏好**：只写 Pod 注解，交给 zoneaware 插件打分，
		// 不产生任何 nodeSelector —— 没有硬约束这条路（理由见上文）。
		Zone              string `json:"zone"`
		ZonePreference    string `json:"zonePreference"`
		NetworkPreference string `json:"networkPreference"`
		// ZoneHard 是**硬亲和**：写进 Pod 模板的 required nodeAffinity（topology.zone In [值]），
		// 不满足就排队，绝不会落到别的区。和上面两个软偏好是两种机制，必须分开表达：
		// 软偏好只影响打分，硬亲和直接过滤候选节点。
		ZoneHard string `json:"zoneHard"`
		// Duration 是这个模拟任务的执行时长（秒）。容器是 sleep 出来的假负载，
		// 时长就是「任务跑多久」本身，所以它是业务参数而不是写死的常量：
		// 演示 gang/排队要短（默认 120 秒，两分钟就该看到 Completed），
		// 要观察长跑占卡效果再调大。
		Duration int64 `json:"duration"`
		// Tidal 表示这个任务**愿意做潮汐负载**：会被 TDM 按时间窗驱逐，也能上 revocable 节点。
		// 落地方式是 Volcano 认识的 Pod 注解 volcano.sh/preemptable=true（TDM 只驱逐这类 Pod，
		// 也只在窗口内放它们上 revocable 节点）。默认 false：普通任务上不了分时机器，
		// 也不会被时间窗踢掉。
		Tidal bool `json:"tidal"`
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

	// 可用区 / 网络只有**软偏好**一种语义：只写 Pod 注解，由 zoneaware 插件（AddNodeOrderFn）打分，
	// 可用区命中 70 分、网络命中 30 分；没有节点可放时会退到别的区照样跑起来 —— 这才是「偏好」。
	//
	// 这里刻意**不**再提供 nodeSelector 那条硬约束路：
	//   - 它和打分是两层完全不同的机制，混在一个字段里时，候选先被砍成一个区，
	//     注解那 70 分还没算就已经没得选，插件等于空转（实测：只写注解时偏好 az2 落 az2、
	//     写个不存在的 az9 也能调度成功；一加 nodeSelector 就只剩排队）；
	//   - 作业被硬约束卡住时，页面只能显示「等卡」，很难和「真的没卡」区分，演示和排障都被拖累。
	// 老字段 zone 继续接受，但语义降级为「可用区软偏好」，不再产生 nodeSelector。
	zonePref := strings.ToLower(strings.TrimSpace(body.ZonePreference))
	if zonePref == "" {
		zonePref = strings.ToLower(strings.TrimSpace(body.Zone))
	}
	netPref := strings.ToLower(strings.TrimSpace(body.NetworkPreference))
	// 硬亲和：只接受集群里真实存在的可用区，避免演示时提交一个 az9 当场变成
	// 「永远 Pending、事件只有一句亲和性不满足」——那种失败是输入错误，不该让调度器背锅。
	zoneHard := strings.ToLower(strings.TrimSpace(body.ZoneHard))
	for _, f := range []struct{ name, val string }{
		{"zonePreference", zonePref}, {"networkPreference", netPref}, {"zoneHard", zoneHard},
	} {
		if f.val == "" {
			continue
		}
		// 这两个值会原样进注解的 value，必须是合法 DNS label，
		// 否则 apiserver 会以「invalid label value」拒绝整个 Job，而错误落在创建之后。
		if !queueNameRe.MatchString(f.val) {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("%s 取值 %q 不是合法的标签值（小写字母 / 数字 / -，如 az1、rdma）", f.name, f.val),
			})
			return
		}
	}
	if body.MinAvailable == 0 {
		body.MinAvailable = body.Replicas
	}
	if body.MinAvailable > body.Replicas {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "minAvailable 不能大于 replicas（gang 永远满足不了）"})
		return
	}
	// 优先级：默认 **不设**（不再默认 gpu-normal）。
	// 早期这里默认填 gpu-normal(500)，接上 Kueue 之后语义就变了：老作业没有
	// priorityClassName（Workload 优先级 0），新提交的作业一律 500 → 每新建一个作业都会
	// 把已在跑的作业抢占掉，用户看到的就是「一提交，别的任务被踢了」。
	// 不设 class 时 Workload 优先级为 0，语义回到纯 FIFO：新建的排在后面。
	if body.PriorityCls != "" {
		if _, err := a.priorityClassValue(context.Background(), body.PriorityCls); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("PriorityClass %q 不存在；可用的有 gpu-urgent(100000) / gpu-high(1000) / gpu-normal(500) / gpu-low(100)", body.PriorityCls),
			})
			return
		}
	}
	// 执行时长：默认 120 秒。上限 86400（一天）——再长的模拟负载没有意义，
	// 只会变成「提交完忘了删、卡池一直被占」的演示垃圾。
	if body.Duration == 0 {
		body.Duration = 120
	}
	if body.Duration < 1 || body.Duration > 86400 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "duration 必须 1..86400 秒"})
		return
	}

	s, _, _ := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "快照未就绪"})
		return
	}
	// 硬亲和的取值必须落在真实可用区上：required nodeAffinity 没有兜底，
	// 写错一个 az9 就是整组 Pod 永远 Pending。宁可提交时 400，也不要留一个死作业在演示里。
	if zoneHard != "" {
		zones := map[string]int{}
		for _, n := range s.Nodes {
			if n.Zone != "" && n.Ready {
				zones[n.Zone]++
			}
		}
		if zones[zoneHard] == 0 {
			var have []string
			for z, c := range zones {
				have = append(have, fmt.Sprintf("%s（%d 节点）", z, c))
			}
			sort.Strings(have)
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("区域硬亲和 %q 在集群里没有可用节点；现有可用区：%s", zoneHard, strings.Join(have, " / ")),
			})
			return
		}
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
	// liveQueue 只负责「这个队列存在吗、冻没冻结」；配额读数一律取快照里那一行
	// （快照已把 Kueue 的 nominalQuota / flavorsReservation 合并进来）。Volcano Queue 不再写
	// capability，直接读 live 对象的 Capability 会永远是 0，超额提示就再也不会出现了。
	if sq := s.queueByName(q.Name); sq != nil {
		q.Capability = sq.Capability
		q.QuotaReserved = sq.QuotaReserved
		q.Admitted = sq.Admitted
	}
	// 队列冻结不拦提交：冻结的语义是「暂停发配额」，不是「不许交作业」。
	// 实测（Kueue v0.21.1 + CQ stopPolicy=Hold）：Job 照样能创建，Workload 立刻生成，
	// 只是 QuotaReserved 条件停在 reason=Suspended / message="ClusterQueue cq-x is inactive"，
	// Job 保持 suspend、一个 Pod 都不创建；解冻后 3 秒内自动准入。
	// 所以这里只留一个提示，不给 409 —— 早先那句「Volcano webhook 会拒绝」既不符合事实，
	// 也把「提交」和「准入」两层语义搅成了一件。
	frozen := queueFrozen(q.State)

	// 准入闸门在 Kueue，所以先确认「这个队列在 Kueue 侧存在」。
	// LocalQueue 缺失时 Kueue 不会给作业建 Workload，Job 会永远 suspend 且页面上没有任何原因——
	// 那是最难排查的一种「卡住」，宁可在这里直接拒绝并说清缺什么。
	if _, err := a.cluster.dyn.Resource(gvrLocalQueue).Namespace(body.Namespace).
		Get(ctx, lqName(body.Queue), metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("队列 %s 在 Kueue 侧没有对应的 LocalQueue %s，作业拿不到准入；先用「新增队列」补齐，或检查队列名", body.Queue, lqName(body.Queue)),
			})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// 超额不拦截：交给 Kueue 排。差别在于「排队」现在是干净排队——
	// 没拿到配额的作业保持 suspend、一个 Pod 都不会创建，而不是先造出一批 Pending Pod 再去抢。
	var quotaNote, frozenNote string
	if frozen {
		// 冻结时只说冻结：再叠一句「超出配额」会把真正的原因埋掉（此时配额根本不会被检查）。
		frozenNote = fmt.Sprintf("队列 %s 已冻结（ClusterQueue %s 处于 Hold）：作业已创建并停在准入前，解冻后自动准入，冻结期间不会创建 Pod",
			q.Name, cqName(q.Name))
	} else if q.Capability > 0 {
		need := body.MinAvailable * body.GPUPerPod
		reserved := q.QuotaReserved
		if q.Admitted == 0 && reserved == 0 {
			reserved = q.Allocated
		}
		// 超出本队列 nominal 不等于会排队：配额已改成「以集群上限为准」（无 borrowingLimit），
		// Kueue 会直接从 cohort / 空闲卡里借。实测 dept-a 显示 8/8 时，再提交 1 卡作业
		// 照样在十几秒内落到 gpu-node-01 Running。
		// 所以只有「集群空闲卡也不够这次的最小可运行集」时才预警，否则不吓人。
		var clusterFree int64
		for _, n := range s.Nodes {
			if n.Ready && !n.Unschedulable {
				clusterFree += n.freeGPU()
			}
		}
		if reserved+need > q.Capability && clusterFree < need {
			quotaNote = fmt.Sprintf("队列 %s 已准入 %d/%d 张（超出部分从集群空闲卡借），本次需要 %d 张，但集群空闲只剩 %d 张：作业会停在 WaitingForQuota / 等空闲卡（Pod 不创建），直到别的作业释放",
				q.Name, reserved, q.Capability, need, clusterFree)
		}
	}
	if _, exists := findJob(s, body.Namespace, body.Name); exists {
		writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("job %s/%s 已存在", body.Namespace, body.Name)})
		return
	}

	// 作业由两个对象拼成：PodGroup 定 gang 形状（Volcano 落地用），batch Job 定业务（Kueue 准入用）。
	// PodGroup 必须比 Job 先建：Job 一旦被 Kueue 放行，Pod 会立刻出现，
	// 那时若 PodGroup 还不存在，Volcano 会自己补一个 podgroup-<uid>，gang 语义就对不上了。
	//
	// 绑定方式用**标签**（`scheduling.volcano.sh/group-name`）：这是 Volcano gang 插件读的那一个，
	// 和手写 YAML 的写法一致。注解 `scheduling.k8s.io/group-name` 同时保留——Kueue 侧的 Pod
	// 归组与 podgroup-controller 走的是注解，两条路都指向同一个 PodGroup，不会分裂成两套 gang。
	podAnn := map[string]interface{}{
		"scheduling.k8s.io/group-name": body.Name,
	}
	// 软偏好只写注解：这是 zoneaware 插件的唯一输入，不参与任何过滤。
	// 硬亲和优先：它已经把候选砍到一个区，再写「偏好另一个区」只会让日志和页面互相矛盾。
	if zonePref != "" && zoneHard == "" {
		podAnn["scheduler.zoneaware.volcano.sh/preferred-zone"] = zonePref
	}
	if netPref != "" {
		podAnn["scheduler.zoneaware.volcano.sh/preferred-network"] = netPref
	}
	podLabels := map[string]interface{}{
		"scheduling.volcano.sh/group-name": body.Name,
	}
	// 潮汐负载：Volcano 里「可被 TDM 驱逐 / 可上 revocable 节点」的唯一开关就是这个注解
	// （内部翻译成 revocable-zone="*"）。挂在 Pod 模板上，PodGroup 也带一份便于查询与排障。
	if body.Tidal {
		podAnn["volcano.sh/preemptable"] = "true"
	}

	// minResources = 整组最小资源需求（minAvailable × 单 Pod 请求）。
	// 这里**只写 cpu / memory，不写 nvidia.com/gpu**：
	// Volcano 的 overcommit / proportion 会把 minResources 当成「入队要占的额度」，
	// 跟队列按 weight 分到的份额比。dept-a 已分配 8 卡、份额约 6 卡时，
	// 任何带 GPU 的 minResources 新作业都会被判 `queue resource quota insufficient`，
	// 表现是「Kueue 说已准入、Pod 也建了，就是不落地」（详见 docs/09 §29）。
	// 配额只由 Kueue 一处裁决；gang 的整组语义靠 minMember，节点级 GPU 靠 task 的 requests。
	minRes := map[string]interface{}{}
	if q, err := scaledQuantity(body.CPU, body.MinAvailable); err == nil {
		minRes["cpu"] = q
	}
	if q, err := scaledQuantity(body.Memory, body.MinAvailable); err == nil {
		minRes["memory"] = q
	}

	pg := map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "PodGroup",
		"metadata": map[string]interface{}{
			"name":      body.Name,
			"namespace": body.Namespace,
			"labels": map[string]interface{}{
				"volcano.sh/job-name": body.Name,
			},
			"annotations": map[string]interface{}{
				"console.created-by": "gpu-scheduler-console",
			},
		},
		"spec": map[string]interface{}{
			"minMember":         body.MinAvailable,
			"minResources":      minRes,
			"queue":             body.Queue,
			"priorityClassName": body.PriorityCls,
		},
	}
	if body.Tidal {
		pg["metadata"].(map[string]interface{})["annotations"].(map[string]interface{})["volcano.sh/preemptable"] = "true"
	}
	_, err = a.cluster.dyn.Resource(gvrPodGroup).Namespace(body.Namespace).
		Create(ctx, &unstructured.Unstructured{Object: pg}, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "同名 PodGroup 已存在"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "创建 PodGroup 失败: " + err.Error()})
		return
	}

	job := map[string]interface{}{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]interface{}{
			"name":      body.Name,
			"namespace": body.Namespace,
			"labels": map[string]interface{}{
				// Kueue 就是靠这个 label 把作业接到 LocalQueue 上的。
				"kueue.x-k8s.io/queue-name": lqName(body.Queue),
			},
			"annotations": map[string]interface{}{
				"console.created-by":    "gpu-scheduler-console",
				"console.queue":         body.Queue,
				"console.min-available": fmt.Sprintf("%d", body.MinAvailable),
				// 执行时长也落到对象上：kubectl describe 就能看出这个作业是多久的模拟负载，
				// 不用去翻提交时填了什么。
				"console.duration": fmt.Sprintf("%ds", body.Duration),
			},
		},
		"spec": map[string]interface{}{
			// suspend=true 是准入闸门的开关：Kueue 准入前 Job 控制器不创建任何 Pod。
			"suspend":     true,
			"parallelism": body.Replicas,
			"completions": body.Replicas,
			// backoffLimit 给 20 而不是 0：被抢占（Volcano preempt）/被 TDM 越窗驱逐的 Pod 会让
			// Job 控制器记失败次数，0 意味着一次就判定 BackoffLimitExceeded，作业再也回不来
			// （终态不可逆）。额度按「累计失败 Pod 数」算，一次批量抢占就烧掉 4~8 次，
			// 20 大约够挨两三轮抢占后还有机会自己爬起来，同时也不至于在页面里长期「偷偷重试」
			// 而看不出发生过事故。详见 docs/10 第 15 条。
			"backoffLimit": int64(20),
			"template": map[string]interface{}{
				"metadata": map[string]interface{}{
					"labels":      podLabels,
					"annotations": podAnn,
				},
				"spec": map[string]interface{}{
					// 落地侧：Pod 交给 Volcano 调度，并按 group-name 与 PodGroup 会合。
					"schedulerName": "volcano",
					"restartPolicy": "OnFailure",
					// 优先级必须进 Pod 模板：Kueue 建 Workload 时从 Pod 继承优先级，
					// 不进模板的话每个作业的 Workload.spec.priority 都是 0，
					// 「置顶」在同优先级里根本没有可比较的差异。
					"priorityClassName": body.PriorityCls,
					// 落点偏好只走注解（zoneaware 打分），Pod 模板上不写 nodeSelector。
					"containers": []interface{}{map[string]interface{}{
						"name":  "worker",
						"image": body.Image,
						// 容器是模拟负载：按 duration 秒睡完正常退出，作业随即 Completed。
						// 时长来自请求参数（默认 120 秒），原先写死 86400 是为了「一直跑着好看」，
						// 结果每提交一次就留一个占卡的常驻作业，卡池被演示作业吃满。
						"command": []interface{}{"sh", "-c", fmt.Sprintf("echo %s running; sleep %d", body.Name, body.Duration)},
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
		},
	}
	// 硬亲和落在 Pod 模板的 required nodeAffinity 上（不是 nodeSelector）：
	// 语义一样是「不满足就不调度」，但 nodeAffinity 会被页面/事件识别成「亲和性不满足」，
	// 和「节点不满足 nodeSelector」区分得开，排障时一眼能看出是用户自己加的条件。
	if zoneHard != "" {
		_ = unstructured.SetNestedMap(job, map[string]interface{}{
			"nodeAffinity": map[string]interface{}{
				"requiredDuringSchedulingIgnoredDuringExecution": map[string]interface{}{
					"nodeSelectorTerms": []interface{}{map[string]interface{}{
						"matchExpressions": []interface{}{map[string]interface{}{
							"key":      "topology.zone",
							"operator": "In",
							"values":   []interface{}{zoneHard},
						}},
					}},
				},
			},
		}, "spec", "template", "spec", "affinity")
	}
	// 没指定优先级时把 priorityClassName 摘掉（空字符串会让 apiserver 校验失败，
	// 写 "gpu-normal" 又会让新作业默认高于老作业、一提交就抢占）。
	if body.PriorityCls == "" {
		delete(job["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{}), "priorityClassName")
		delete(pg["spec"].(map[string]interface{}), "priorityClassName")
	}
	// 落点偏好也记到 Job 注解上：kubectl describe 就能看到这个作业当初要的是哪个区/哪种网络，
	// 不用去翻提交时填了什么。
	jobAnn := job["metadata"].(map[string]interface{})["annotations"].(map[string]interface{})
	if zonePref != "" {
		jobAnn["console.zone-preference"] = zonePref
	}
	if netPref != "" {
		jobAnn["console.network-preference"] = netPref
	}
	if zoneHard != "" {
		// 硬亲和是「作业自己的约束」，不只写偏好：页面要靠它把软硬两种落点意图分开显示。
		jobAnn["console.zone-hard"] = zoneHard
	}
	// 潮汐标记也记一笔：页面上要能一眼看出「这个作业会被时间窗踢」，
	// 否则它在窗口外被驱逐时，看起来就像调度器自己乱杀 Pod。
	if body.Tidal {
		jobAnn["console.tidal"] = "true"
	}
	jobObj, err := a.cluster.dyn.Resource(gvrBatchJob).Namespace(body.Namespace).
		Create(ctx, &unstructured.Unstructured{Object: job}, metav1.CreateOptions{})
	if err != nil {
		// Job 没建成，PodGroup 就是孤儿（会占着 gang 名额），回滚掉再报错。
		_ = a.cluster.dyn.Resource(gvrPodGroup).Namespace(body.Namespace).Delete(ctx, body.Name, metav1.DeleteOptions{})
		if apierrors.IsAlreadyExists(err) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "作业已存在"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// 补 ownerReference，让删 Job 时 PodGroup 跟着走，不留孤儿。
	// uid 必须是 **Job 的 uid**：写错了（比如写成 PodGroup 自己的）垃圾回收器会认为宿主已消失，
	// 一秒内就把刚建好的 PodGroup 删掉，现场表现是「作业跑起来了但没有 gang」。
	if uid := jobObj.GetUID(); uid != "" {
		patch := fmt.Sprintf(`{"metadata":{"ownerReferences":[{"apiVersion":"batch/v1","kind":"Job","name":%q,"uid":%q}]}}`,
			body.Name, uid)
		_, _ = a.cluster.dyn.Resource(gvrPodGroup).Namespace(body.Namespace).
			Patch(ctx, body.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	}

	// 落点意图也写进审计：出现「为什么落在这个区」的疑问时，这行就是答案。
	var placeNote string
	if zoneHard != "" {
		placeNote += "，可用区硬亲和 " + zoneHard + "（required nodeAffinity，别的区一律不调度）"
	}
	if zonePref != "" && zoneHard == "" {
		placeNote += "，可用区偏好 " + zonePref + "（软，打分）"
	}
	if netPref != "" {
		placeNote += "，网络偏好 " + netPref + "（软，打分）"
	}
	if body.Tidal {
		placeNote += "，潮汐负载（preemptable，窗口外会被 TDM 驱逐）"
	}
	submitDetail := fmt.Sprintf("提交作业 %s：队列 %s，%d Pod × %d 卡（minAvailable=%d，%s，执行 %d 秒%s）",
		body.Name, body.Queue, body.Replicas, body.GPUPerPod, body.MinAvailable, priorityLabel(body.PriorityCls), body.Duration, placeNote)
	submitResult := "ok"
	var submitNotes []string
	submitNotes = append(submitNotes, "作业以 suspend 状态交给 Kueue "+lqName(body.Queue)+" 排队准入")
	if quotaNote != "" {
		submitResult = "warn"
		submitNotes = append(submitNotes, "已超出队列配额："+quotaNote)
	}
	if frozenNote != "" {
		submitResult = "warn"
		submitNotes = append(submitNotes, "提交到已冻结队列，等待解冻后准入："+frozenNote)
	}
	a.audit.add(AuditEntry{Action: "submit", Target: "job/" + body.Namespace + "/" + body.Name, Result: submitResult,
		Detail: submitDetail, Note: strings.Join(submitNotes, "；")})
	out := map[string]interface{}{"ok": true, "name": body.Name, "namespace": body.Namespace}
	// 先让后台重扫一次，再返回：前端拿到 200 紧接着 GET /api/web 就能看见这个作业，
	// 不用等下一个快照 tick（否则页面看起来像「没刷新」）。
	a.refresh(ctx)
	if quotaNote != "" {
		out["warning"] = quotaNote
		out["queued"] = true
	}
	if frozenNote != "" {
		out["note"] = frozenNote
		out["frozen"] = true
		out["queued"] = true
	}
	writeJSON(w, http.StatusOK, out)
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
