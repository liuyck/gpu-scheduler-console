package main

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// 这个文件只做一件事：把集群快照翻译成**原型 index.html 自己的数据结构**。
//
// 为什么要单独一层：原型页面（Scheduler/Scheduler/index.html）里的数组形状是固定的
// NODES[{name,model,zone,net,slots[]}] / QUEUES[{name,dept,cap,used,lend,borrow,queued,state}]
// / JOBS[{name,queue,gpu,pods,min,prio,state,node,time,reason}] / EVENTS[{t,lv,msg,meta}]。
// 页面不该为了对齐后端字段去改渲染代码，所以把「字段改名、单位换算、时间格式化」全部放在后端做，
// 前端只负责赋值 + 调原型已有的 render 函数。

type webKPI struct {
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
	Capability  int64   `json:"capabilitySum"`
}

type webQueue struct {
	Name     string `json:"name"`
	Dept     string `json:"dept"`
	Cap      int64  `json:"cap"`
	Used     int64  `json:"used"`
	Lend     int64  `json:"lend"`
	Borrow   int64  `json:"borrow"`
	Queued   int64  `json:"queued"`
	State    string `json:"state"`
	System   bool   `json:"system"`
	Deserved int64  `json:"deserved"`
	// Guar 是 spec.guarantee 的卡数。页面「改配额」要把当前保底值回填进表单，
	// 否则一次提交就会把它写成 0——那是改配额顺带清空保底，不能靠前端猜。
	Guar int64 `json:"guar"`
}

type webJob struct {
	Name      string   `json:"name"`
	NS        string   `json:"ns"`
	Queue     string   `json:"queue"`
	GPU       int64    `json:"gpu"`
	GPUPerPod int64    `json:"gpuPerPod"`
	Pods      int64    `json:"pods"`
	Min       int64    `json:"min"`
	Prio      int64    `json:"prio"`
	State     string   `json:"state"`
	Node      string   `json:"node"`
	Time      string   `json:"time"`
	Reason    string   `json:"reason"`
	ReasonTag string   `json:"reasonLabel"`
	Orphan    bool     `json:"orphan"`
	Evidence  []string `json:"evidence"`
}

type webNode struct {
	Name  string   `json:"name"`
	Model string   `json:"model"`
	Zone  string   `json:"zone"`
	Net   string   `json:"net"`
	GPU   int64    `json:"gpu"`
	Used  int64    `json:"used"`
	Free  int64    `json:"free"`
	Ready bool     `json:"ready"`
	Slots []string `json:"slots"`
}

type webEvent struct {
	T    string `json:"t"`
	LV   string `json:"lv"`
	Msg  string `json:"msg"`
	Meta string `json:"meta"`
}

func (a *App) handleWeb(w http.ResponseWriter, r *http.Request) {
	s, reasons, errMsg := a.current()
	if s == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "集群快照尚未就绪: " + errMsg})
		return
	}
	queues := a.queueViews(s)
	jobs := a.jobViews(s, reasons)
	nodes := a.nodeViews(s)

	var kpi webKPI
	kpi.Nodes = len(nodes)
	for _, n := range nodes {
		kpi.GPU += n.GPU
		kpi.Used += n.Used
		if int(n.GPU) > kpi.CardsPerNod {
			kpi.CardsPerNod = int(n.GPU)
		}
	}
	kpi.Free = kpi.GPU - kpi.Used
	if kpi.GPU > 0 {
		kpi.Utilization = float64(kpi.Used) / float64(kpi.GPU)
	}

	outQ := make([]webQueue, 0, len(queues))
	for _, q := range queues {
		// 页面要的是「正常 / 冻结」两个词，而不是 Volcano 的 Open/Closed —— 保持原型文案。
		state := "正常"
		if q.State != "" && q.State != "Open" {
			state = "冻结"
		}
		outQ = append(outQ, webQueue{
			Name: q.Name, Dept: q.Dept, Cap: q.Capability, Used: q.Used,
			Lend: q.Lendable, Borrow: q.Borrowed, Queued: q.Queued,
			State: state, System: q.System, Deserved: q.Deserved, Guar: q.Guarantee,
		})
		if !q.System {
			kpi.Borrowed += q.Borrowed
			kpi.Lendable += q.Lendable
			kpi.Capability += q.Capability
		}
	}

	outJ := make([]webJob, 0, len(jobs))
	for _, j := range jobs {
		if j.State == "Pending" || j.State == "Preempted" {
			kpi.QueuedJobs++
			kpi.QueuedGPU += j.GPURequired
		}
		r2 := reasons[j.Namespace+"/"+j.Name]
		// 正文只放 detail：label 是短分类（「已完成」「Gang 无法满足」），拼在 detail 前面会出现
		// 「已完成：作业已完成（phase=Completed）」这种同义重复。label 单独放 reasonLabel 给前端做标签。
		reason := strings.TrimSpace(r2.Detail)
		if reason == "" {
			reason = strings.TrimSpace(r2.Label)
		}
		if reason == "" {
			reason = "—"
		}
		node := "—"
		if len(j.Nodes) > 0 {
			node = strings.Join(j.Nodes, ", ")
		}
		outJ = append(outJ, webJob{
			Name: j.Name, NS: j.Namespace, Queue: j.Queue,
			GPU: j.GPUTotal, GPUPerPod: j.GPUPerPod, Pods: j.Replicas, Min: j.MinMember,
			Prio: j.Priority, State: j.State, Node: node,
			Time: j.CreatedAt, Reason: reason, ReasonTag: r2.Label,
			Orphan: j.Orphan, Evidence: r2.Evidence,
		})
	}

	outN := make([]webNode, 0, len(nodes))
	for _, n := range nodes {
		// 节点型号：实例类型 + 卡型都来自真实节点 label。
		// 不能再优先取 node.kubernetes.io/instance-type——在 k3s 上它是 "k3s"（系统类型），
		// 会被当成机型显示成「k3s」，等于拿集群发行版冒充硬件型号。
		model := n.Labels["instance-type"]
		if model == "" {
			model = n.Labels["node.kubernetes.io/instance-type"]
		}
		if model == "" {
			model = "GPU 节点"
		}
		if g := n.Labels["gpu-type"]; g != "" {
			model += " · gpu-type=" + g
		}
		slots := make([]string, 0, len(n.Slots))
		for _, sl := range n.Slots {
			// 原型支持 used/reserved/free/fault 四态；控制台没有「预留」语义（README 已说明），
			// 因此只回三态，页面图例也同步去掉「预留」。
			state := sl.State
			if state != "used" && state != "fault" {
				state = "free"
			}
			slots = append(slots, state)
		}
		outN = append(outN, webNode{
			Name: n.Name, Model: model, Zone: n.Zone, Net: n.Network,
			GPU: n.GPU, Used: n.Used, Free: n.Free, Ready: n.Ready, Slots: slots,
		})
	}

	// 事件：原型字段是 t(时分秒) / lv / msg / meta，且 msg 允许内嵌 <b>。
	raw := a.events.list(200)
	outE := make([]webEvent, 0, len(raw))
	for _, e := range raw {
		meta := e.Meta
		if e.Count > 1 {
			meta = fmt.Sprintf("%s · 合并 %d 条", meta, e.Count)
		}
		if e.Source != "" {
			meta = fmt.Sprintf("%s · 来源 %s", meta, e.Source)
		}
		outE = append(outE, webEvent{
			T:    e.Time.Local().Format("15:04:05"),
			LV:   e.Level,
			Msg:  e.Message,
			Meta: strings.TrimPrefix(meta, " · "),
		})
	}

	warnings := append([]string{}, s.Problems...)
	if kpi.Capability > kpi.GPU && kpi.GPU > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"队列配额之和 %d 张 > 集群总卡数 %d 张：份额（deserved）会被按比例压缩，借用/配额读数不再代表真实余量",
			kpi.Capability, kpi.GPU))
	}
	for _, q := range queues {
		if q.System && q.Used > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"系统默认队列占用 %d 张卡：有工作负载没绑定部门队列（Kueue 准入的 Pod 需带 volcano.sh/queue-name 注解），部门配额对它们不生效",
				q.Used))
		}
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"kpi":         kpi,
		"queues":      outQ,
		"jobs":        outJ,
		"nodes":       outN,
		"events":      outE,
		"warnings":    warnings,
		"snapshotAt":  s.At.Local().Format("15:04:05"),
		"scheduler":   map[string]interface{}{"name": "volcano", "version": s.SchedulerVer, "healthy": len(s.SchedulerPods) > 0},
		"generatedAt": time.Now().Format(time.RFC3339),
	})
}
