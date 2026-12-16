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
}

type webJob struct {
	Name      string `json:"name"`
	NS        string `json:"ns"`
	Queue     string `json:"queue"`
	GPU       int64  `json:"gpu"`
	GPUPerPod int64  `json:"gpuPerPod"`
	Pods      int64  `json:"pods"`
	Min       int64  `json:"min"`
	// Running 是这个作业当前真正跑起来的 Pod 数。
	// 任务列表第 4 列要回答的是「gang 到没到 minMember」，那就必须用 running 和 min 比，
	// 而不是拿两个配置值相除（min/replicas 永远是个常量，跟有没有跑起来无关）。
	Running   int64    `json:"running"`
	Prio      int64    `json:"prio"`
	State     string   `json:"state"`
	Node      string   `json:"node"`
	Time      string   `json:"time"`
	Reason    string   `json:"reason"`
	ReasonTag string   `json:"reasonLabel"`
	Orphan    bool     `json:"orphan"`
	Evidence  []string `json:"evidence"`
	// 落点偏好：只写注解，由 zoneaware 插件打分。
	// 页面上要能看到作业当初要的是哪个区 / 哪种网络，否则「要了 az1 却落 az2」看起来像 bug。
	ZonePref string `json:"zonePref"`
	NetPref  string `json:"netPref"`
	// ZoneHard 是硬亲和（required nodeAffinity 到 topology.zone），和上面两个软偏好不是一种东西：
	// 软偏好落错区仍会跑起来，硬亲和落不下就排队，页面必须能分开说。
	ZoneHard string `json:"zoneHard"`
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

// isDistroName 判断 instance-type 标签是不是发行版名字（k3s / kind / minikube / k3d），
// 这类值只说明"用什么装的集群"，不是硬件型号，不能当机型显示。
func isDistroName(v string) bool {
	s := strings.ToLower(v)
	for _, p := range []string{"k3s", "k3d", "kind", "minikube", "microk8s", "eks", "kubeadm"} {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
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

	// 卡池只算 Ready 节点。换主机名、重装 k3s 之后，集群里会留下 NotReady 的**旧节点对象**
	// （Node 名字不可改，重新注册就是新建一个对象，老的不会自己消失）。它们没有 kubelet、
	// 永远不会有 Pod，但 capacity 里那 8 张卡还在——算进总量就会出现「3 台各 8 卡的集群
	// 显示 48 张卡、6 台节点」，卡位页也跟着多出 3 张永远空着的卡片。
	liveNodes := make([]apiNode, 0, len(nodes))
	var notReady []string
	for _, n := range nodes {
		if n.Ready {
			liveNodes = append(liveNodes, n)
			continue
		}
		notReady = append(notReady, n.Name)
	}

	var kpi webKPI
	kpi.Nodes = len(liveNodes)
	for _, n := range liveNodes {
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
			State: state, System: false, Deserved: q.Deserved,
		})
		kpi.Borrowed += q.Borrowed
		kpi.Lendable += q.Lendable
		kpi.Capability += q.Capability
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
			GPU: j.GPUTotal, GPUPerPod: j.GPUPerPod, Pods: j.Replicas, Min: j.MinMember, Running: j.Running,
			Prio: j.Priority, State: j.State, Node: node,
			Time: j.CreatedAt, Reason: reason, ReasonTag: r2.Label,
			Orphan: j.Orphan, Evidence: r2.Evidence,
			ZonePref: j.Annotations["console.zone-preference"],
			NetPref:  j.Annotations["console.network-preference"],
			ZoneHard: j.Annotations["console.zone-hard"],
		})
	}

	outN := make([]webNode, 0, len(liveNodes))
	for _, n := range liveNodes {
		// 机型显示优先级：
		// 1) 注解 gpu-console/model —— 给人看的展示名。label 的 value 只能是字母数字和 -_.，
		//    「Ascend 910B 64G」这种带空格的型号塞不进 label，只能放注解里。
		// 2) label instance-type —— 手打的硬件型号。
		// 3) label node.kubernetes.io/instance-type —— 在 k3s/kind/minikube 上是**发行版**名字，
		//    拿它当型号会显示成「k3s」（换主机名重注册后只剩这一个标签），所以发行版名字要跳过。
		// 4) label gpu-type —— 至少能看出卡型。
		model := n.Annotations["gpu-console/model"]
		fromAnnotation := model != ""
		if model != "" {
			// 注解就是权威展示名，不再拼 gpu-type 后缀，避免原型里出现「Ascend 910B 64G · gpu-type=a100」
		} else if model = n.Labels["instance-type"]; model == "" {
			if inst := n.Labels["node.kubernetes.io/instance-type"]; inst != "" && !isDistroName(inst) {
				model = inst
			}
		}
		if model == "" {
			model = n.Labels["gpu-type"]
		}
		if model == "" {
			model = "GPU 节点"
		}
		if g := n.Labels["gpu-type"]; g != "" && !fromAnnotation && !strings.Contains(model, g) {
			model += " · gpu-type=" + g
		}
		slots := make([]string, 0, len(n.Slots))
		for _, sl := range n.Slots {
			// 卡位只有 used / free 两态：控制台没有「预留」语义（README 已说明），
			// 「故障」也已取消（假集群里没有真实的卡级故障信号，红格只会误导）。
			state := "free"
			if sl.State == "used" {
				state = "used"
			}
			slots = append(slots, state)
		}
		// 空字符串在原型里会渲染成 "zone=  ·  net=" 这种半截样子（看着像页面坏了，其实是标签丢了），
		// 所以显式给一个"未标注"，配合上面的告警一起说明。
		zone, net := n.Zone, n.Network
		if zone == "" {
			zone = "未标注"
		}
		if net == "" {
			net = "未标注"
		}
		outN = append(outN, webNode{
			Name: n.Name, Model: model, Zone: zone, Net: net,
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
	if len(notReady) > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"%d 台节点 NotReady（未计入卡池）：%s。换主机名或重装节点会留下旧节点对象，确认上面没有业务后 `kubectl delete node <名字>` 清掉，卡位页才会干净",
			len(notReady), strings.Join(notReady, "、")))
	}
	// zone/net 列空着不是"没数据"，是标签真的丢了：换主机名后新节点对象是全新注册的，
	// topology.zone / network.class 这些手打标签不会跟着过来，zoneaware 插件也就没法打分了。
	var noZone []string
	for _, n := range liveNodes {
		if n.GPU > 0 && (n.Zone == "" || n.Network == "") {
			noZone = append(noZone, n.Name)
		}
	}
	if len(noZone) > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"%s 缺少 topology.zone / network.class 标签：卡位页 zone/network 列为空，zoneaware 的亲和与打分也会失效（kubectl label node <名字> topology.zone=az1 network.class=rdma）",
			strings.Join(noZone, "、")))
	}
	if kpi.Capability > kpi.GPU && kpi.GPU > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"队列配额之和 %d 张 > 集群总卡数 %d 张：份额（deserved）会被按比例压缩，借用/配额读数不再代表真实余量",
			kpi.Capability, kpi.GPU))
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
