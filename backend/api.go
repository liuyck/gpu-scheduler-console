package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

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
}

type apiJob struct {
	Name          string   `json:"name"`
	Namespace     string   `json:"namespace"`
	Queue         string   `json:"queue"`
	Kind          string   `json:"kind"`
	GPUPerPod     int64    `json:"gpuPerPod"`
	Replicas      int64    `json:"replicas"`
	MinMember     int64    `json:"minMember"`
	GPURequired   int64    `json:"gpuRequired"`
	Priority      int64    `json:"priority"`
	PriorityClass string   `json:"priorityClass"`
	State         string   `json:"state"`
	Nodes         []string `json:"nodes"`
	Pods          []string `json:"pods"`
	Running       int64    `json:"running"`
	Pending       int64    `json:"pending"`
	CreatedAt     string   `json:"createdAt"`
	AgeSeconds    int64    `json:"ageSeconds"`
	Reason        string   `json:"reason"`
	ReasonCode    string   `json:"reasonCode"`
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
		v := apiQueue{
			Name: q.Name, Dept: q.Dept, Capability: q.Capability, Guarantee: q.Guarantee,
			Used: q.Allocated, Deserved: q.Deserved, Pending: q.Pending, Running: q.Running,
			Inqueue: q.Inqueue, State: q.State, Reclaimable: q.Reclaimable, Weight: q.Weight,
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
		if q.Allocated > deserved {
			v.Borrowed = q.Allocated - deserved
		}
		if q.Capability > deserved {
			v.Lendable = q.Capability - deserved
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
		if r.Code == ReasonFrozen && state == "Pending" {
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
		gpuPerPod := j.GPUPerPod
		if gpuPerPod == 0 {
			gpuPerPod = 1
		}
		out = append(out, apiJob{
			Name: j.Name, Namespace: j.Namespace, Queue: j.Queue, Kind: j.Kind,
			GPUPerPod: gpuPerPod, Replicas: j.Replicas, MinMember: minMember,
			GPURequired: minMember * gpuPerPod, Priority: j.Priority, PriorityClass: j.PriorityCls,
			State: state, Nodes: j.NodeNames, Pods: j.Pods, Running: j.Running, Pending: j.Pending,
			CreatedAt: j.CreatedAt.Format("01-02 15:04"), AgeSeconds: int64(time.Since(j.CreatedAt).Seconds()),
			Reason: r.Detail, ReasonCode: r.Code,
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
		t.Borrowed += q.Borrowed
		t.Lendable += q.Lendable
	}

	out := map[string]interface{}{
		"updatedAt": time.Now().Format(time.RFC3339),
		"totals":    t,
		"scheduler": sched{Name: "volcano", Version: s.SchedulerVer, Pods: s.SchedulerPods, Healthy: len(s.SchedulerPods) > 0},
		"queues":    queues,
		"jobs":      jobs,
		"events":    a.events.list(8),
		"warnings":  s.Problems,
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
	writeJSON(w, http.StatusOK, map[string]interface{}{"jobs": a.jobViews(s, reasons)})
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
	for _, j := range s.Jobs {
		if j.Namespace == ns && j.Name == name {
			r2 := reasons[ns+"/"+name]
			writeJSON(w, http.StatusOK, map[string]interface{}{
				"job":            j,
				"reason":         r2,
				"conditions":     j.Conditions,
				"evidenceSource": "podgroup.status.conditions / queue.status / node allocatable",
				"kubectl": []string{
					fmt.Sprintf("kubectl -n %s get podgroup %s -o yaml", ns, name),
					fmt.Sprintf("kubectl -n %s get vcjob %s -o yaml", ns, name),
					fmt.Sprintf("kubectl -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep %s", name),
				},
			})
			return
		}
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
}

// 置顶：把 PodGroup / VolcanoJob 的优先级提到最高，parity 上等价于业务里的「插队」
func (a *App) handlePriority(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	body := struct {
		PriorityClass string `json:"priorityClass"`
		Priority      int64  `json:"priority"`
	}{PriorityClass: "gpu-urgent", Priority: 100000}
	_ = json.NewDecoder(r.Body).Decode(&body)

	var actions []string
	if _, err := a.cluster.dyn.Resource(gvrVcJob).Namespace(ns).Patch(ctx, name,
		types.MergePatchType,
		[]byte(fmt.Sprintf(`{"spec":{"priorityClassName":%q}}`, body.PriorityClass)),
		metav1.PatchOptions{}); err == nil {
		actions = append(actions, "vcjob.spec.priorityClassName="+body.PriorityClass)
	}
	// PodGroup 名不是 job 名（真实集群里是 "<job>-<uid>"），所以按 ownerReferences 找宿主 PodGroup
	if pgName, ok := a.podGroupOfJob(ctx, ns, name); ok {
		if _, err := a.cluster.dyn.Resource(gvrPodGroup).Namespace(ns).Patch(ctx, pgName,
			types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"priority":%d}}`, body.Priority)),
			metav1.PatchOptions{}); err == nil {
			actions = append(actions, fmt.Sprintf("podgroup.spec.priority=%d", body.Priority))
		}
	}
	if len(actions) == 0 {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "patch failed"})
		return
	}
	a.events.add(Event{Time: time.Now(), Level: "warn", Kind: "action", Subject: name,
		Message: fmt.Sprintf("<b>%s</b> 被手动置顶，优先级提升到 %s", name, body.PriorityClass),
		Meta:    "操作来源：控制台；Volcano 下一轮 session 生效", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "applied": actions})
}

// 驱逐：删除该任务的 Pod，由 VolcanoJob controller 重建并重新排队
func (a *App) handleEvict(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	pods, err := a.cluster.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: "volcano.sh/job-name=" + name,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	deleted := 0
	for _, p := range pods.Items {
		if err := a.cluster.cs.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{}); err == nil {
			deleted++
		}
	}
	a.events.add(Event{Time: time.Now(), Level: "err", Kind: "action", Subject: name,
		Message: fmt.Sprintf("<b>%s</b> 被手动驱逐，删除 %d 个 Pod", name, deleted),
		Meta:    "操作来源：控制台；Pod 由控制器重建后重新进入 gang 判定", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "deleted": deleted})
}

// podGroupOfJob 找出某个 vcjob 对应的 PodGroup 名
func (a *App) podGroupOfJob(ctx context.Context, ns, job string) (string, bool) {
	list, err := a.cluster.dyn.Resource(gvrPodGroup).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", false
	}
	for _, item := range list.Items {
		for _, ref := range item.GetOwnerReferences() {
			if ref.Kind == "Job" && ref.Name == job {
				return item.GetName(), true
			}
		}
	}
	for _, item := range list.Items {
		if item.GetName() == job {
			return job, true
		}
	}
	return "", false
}

// 冻结 / 解冻队列
func (a *App) handleQueueState(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body := struct {
		State string `json:"state"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.State == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "state 必填：Open / Closed"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	// Volcano v1.12 把队列状态搬到了 status 子资源（spec.state 已从 CRD 里删掉，
	// 直接 patch spec.state 会被 apiserver 当 unknown field 静默丢弃，看起来"操作成功但没生效"）。
	// 所以这里走 status 子资源，并在关闭时给出真实反馈。
	_, err := a.cluster.dyn.Resource(gvrQueue).Patch(ctx, name, types.MergePatchType,
		[]byte(fmt.Sprintf(`{"status":{"state":%q}}`, body.State)), metav1.PatchOptions{}, "status")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	lv := "warn"
	if body.State == "Open" {
		lv = "ok"
	}
	a.events.add(Event{Time: time.Now(), Level: lv, Kind: "action", Subject: name,
		Message: fmt.Sprintf("队列 <b>%s</b> 被手动设置为 %s", name, body.State),
		Meta:    "操作来源：控制台；冻结只拦截新任务入队，已在跑的 Pod 不受影响", Source: "console-action"})
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "state": body.State})
}

func (a *App) handleMeta(w http.ResponseWriter, r *http.Request) {
	s, _, errMsg := a.current()
	out := map[string]interface{}{"error": errMsg, "problems": []string{}}
	if s != nil {
		out["problems"] = s.Problems
		out["workloads"] = len(s.Workloads)
		out["gpuResource"] = gpuResource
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
