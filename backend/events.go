package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
)

type Event struct {
	ID      string    `json:"id"`
	Time    time.Time `json:"time"`
	Level   string    `json:"level"` // ok | warn | err | info
	Kind    string    `json:"kind"`
	Subject string    `json:"subject"`
	Message string    `json:"message"`
	Meta    string    `json:"meta"`
	Source  string    `json:"source"`
	// Count 是「同样一句话重复了几次」。第三轮 D13 指出：节点卡位变化、Pod can possibly be assigned
	// 这类事件会成批刷屏，257 条里 92 条是重复。与其把它们都塞进时间线，不如合并成一条并计数。
	Count int `json:"count"`
}

type eventStore struct {
	mu     sync.RWMutex
	events []Event
	seen   map[string]bool
	state  map[string]string
}

func newEventStore() *eventStore {
	return &eventStore{seen: map[string]bool{}, state: map[string]string{}}
}

// jobScoped 决定一条事件要不要进时间线：**只留任务（作业）自己的事件**。
//
// 起因：事件页被节点卡位变化、逐 Pod 的调度流水（Successfully assigned ... to ...）、
// 队列 allocated 数字跳动塞满，真正要看的"这个作业为什么没跑起来/为什么被踢"反而翻不到。
// 现在只保留两类：
//
//	job       —— 作业本身的阶段变化、被抢占/回收、Job 对象的 k8s 事件
//	podgroup  —— 这个作业的 gang 无法满足（Volcano 的 Unschedulable 结论）
//
// 节点、Pod、队列、Workload 的事件一律不进：节点的卡位看「节点与卡位」页，队列的动作看
// 「操作记录」，Pod 级流水属于 kubectl describe 的事，逐 Pod 事件反而把因果拆碎。
// 过滤放在 add() 入口而不是展示层，环形缓冲里也不再存这些，翻页/计数不会被稀释。
func jobScoped(kind string) bool {
	switch kind {
	case "job", "podgroup":
		return true
	}
	return false
}

func (e *eventStore) add(ev Event) {
	if !jobScoped(ev.Kind) {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}
	if ev.ID == "" {
		ev.ID = fmt.Sprintf("%d-%s", time.Now().UnixNano(), ev.Subject)
	}
	if e.seen[ev.ID] {
		return
	}
	e.seen[ev.ID] = true
	// 合并窗口内的同文事件：同 kind + 同 subject + 同 message + 同 level，10 分钟内只留一条并累加次数。
	// 时间戳取最新一次（让它在时间线上待在「刚刚发生过」的位置），meta 保留第一次的原文。
	for i := range e.events {
		old := &e.events[i]
		if old.Kind == ev.Kind && old.Subject == ev.Subject && old.Message == ev.Message && old.Level == ev.Level {
			if ev.Time.Sub(old.Time) < 10*time.Minute || old.Time.Sub(ev.Time) < 10*time.Minute {
				old.Count++
				if ev.Time.After(old.Time) {
					old.Time = ev.Time
				}
				return
			}
		}
	}
	if ev.Count == 0 {
		ev.Count = 1
	}
	// 按时间倒序插入。原先用的是头插（append 到最前），但三个来源各自追加的时机不同：
	// console-diff 是「这一刻」，k8s-event 是「事件发生那一刻」，头插会让 16:15 的事件
	// 排在 17:36 前面，时间线彻底失去追溯价值（验收口径里事件正是唯一的证据链）。
	pos := len(e.events)
	for i := range e.events {
		if e.events[i].Time.Before(ev.Time) {
			pos = i
			break
		}
	}
	e.events = append(e.events, Event{})
	copy(e.events[pos+1:], e.events[pos:])
	e.events[pos] = ev
	if len(e.events) > 400 {
		e.events = e.events[:400]
	}
}

func (e *eventStore) list(limit int) []Event {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if limit <= 0 || limit > len(e.events) {
		limit = len(e.events)
	}
	out := make([]Event, limit)
	copy(out, e.events[:limit])
	return out
}

// setState 返回旧值，用于 diff
func (e *eventStore) setState(key, val string) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	old, ok := e.state[key]
	e.state[key] = val
	return old, ok
}

// ---------------------------------------------------------------- 快照 diff

// diff 把两次快照之间的变化翻译成调度事件。
// 背景：Volcano 并没有「事件流 API」，它只写对象 status 与少量 k8s Event，
// 所以控制台必须自己做状态差分，这一点在 docs/02 里作为原型诊断结论写清楚。
func (a *App) diff(s *snapshot) {
	for _, j := range s.Jobs {
		key := "job/" + j.Namespace + "/" + j.Name
		phase := j.Phase
		if phase == "" {
			phase = "Pending"
		}
		old, ok := a.events.setState(key, phase)
		if !ok || old == phase {
			continue
		}
		lv := "warn"
		msg := fmt.Sprintf("<b>%s</b> 状态 %s → %s", j.Name, old, phase)
		meta := fmt.Sprintf("queue=%s · minMember=%d · %d 卡/Pod", j.Queue, j.MinMember, j.GPUPerPod)
		switch phase {
		case "Running":
			lv = "ok"
			msg = fmt.Sprintf("<b>%s</b> gang 满足，%d 个 Pod 全部调度", j.Name, j.Running)
			if len(j.NodeNames) > 0 {
				meta += " · 节点 " + strings.Join(j.NodeNames, ",")
			}
		case "Completed":
			lv = "ok"
		case "Failed", "Aborted":
			lv = "err"
		}
		a.events.add(Event{Time: time.Now(), Level: lv, Kind: "job", Subject: j.Name, Message: msg, Meta: meta, Source: "console-diff"})
	}

	// 抢占 / 回收也要进时间线。
	//
	// 这一段的来源是 Workload 的 Evicted/Preempted 条件，不是 k8s Event：
	// k8s Event 一小时就过期，而「这个作业是被抢走的」是必须长期追得到的事实——
	// 否则时间线上只剩「Pending → 等配额」，读者永远看不出它曾经在跑。
	// 时间用条件里的 lastTransitionTime（真实的抢占时刻），不用「发现它的那一刻」。
	for _, j := range s.Jobs {
		if j.LastPreemptAt.IsZero() {
			continue
		}
		key := "preempt/" + j.Namespace + "/" + j.Name
		sig := j.LastPreemptAt.Format(time.RFC3339Nano)
		if old, ok := a.events.setState(key, sig); ok && old == sig {
			continue
		}
		by := j.Preemptor
		if by == "" {
			by = "其他队列"
		}
		gpu := j.MinMember
		if gpu <= 0 {
			gpu = j.Replicas
		}
		if gpu <= 0 {
			gpu = 1
		}
		if j.GPUPerPod > 0 {
			gpu *= j.GPUPerPod
		}
		msg := fmt.Sprintf("<b>%s</b> 被队列 <b>%s</b> 抢占（%s）：释放 %d 张卡，Pod 已全部删除、作业回到 suspend，重新排队等配额",
			j.Name, by, preemptKindCN(j.PreemptReason), gpu)
		meta := fmt.Sprintf("来源：Workload condition Evicted=True · 原文：%s · preemptee=%s · 抢占时刻 %s",
			oneLine(j.PreemptMsg), j.Queue, j.LastPreemptAt.Local().Format("2006-01-02 15:04:05"))
		a.events.add(Event{
			Time: j.LastPreemptAt, Level: "err", Kind: "job", Subject: j.Name,
			Message: msg, Meta: meta, Source: "kueue-condition",
		})
	}

	for _, j := range s.Jobs {
		// 已结束的作业不再产出「gang 无法满足」：PodGroup 上的 Unschedulable 是它当初排队时留下的，
		// 作业已经 Completed 还往时间线上刷一条「整组放不下」，等于把历史当成现状。
		switch j.Phase {
		case "Completed", "Complete", "Succeeded", "Failed", "Aborted":
			continue
		}
		// 已经有 Pod 跑起来的作业同理：PodGroup 上可能还挂着排队阶段的 Unschedulable，
		// 拿它当「此刻整组放不下」就是在讲历史（而且会配上「集群空闲 16 张却放不下」这种自相矛盾的话）。
		if j.Running > 0 {
			continue
		}
		for _, c := range j.Conditions {
			if c.Type != "Unschedulable" && !strings.Contains(strings.ToLower(c.Reason), "unschedulable") {
				continue
			}
			key := "pg/" + j.Namespace + "/" + j.Name
			old, ok := a.events.setState(key, c.Reason+"|"+c.Message)
			if ok && old == c.Reason+"|"+c.Message {
				continue
			}
			// 第三轮 D10：原型的事件是「可读结论」，我们之前把 Volcano 的英文原文直出
			// （8/8 tasks in gang unschedulable: ...），用户读不出「还差几张卡」。
			// 现在把能算的都算出来写进正文，英文原文保留在 meta 里可追溯。
			minMember := j.MinMember
			if minMember <= 0 {
				minMember = j.Replicas
			}
			gpuPerPod := j.GPUPerPod
			if gpuPerPod <= 0 {
				gpuPerPod = 1
			}
			need := minMember * gpuPerPod
			free := s.freeGPU()
			gap := need - free
			concl := fmt.Sprintf("<b>%s</b> gang 无法满足：最小可运行集需要 %d 张卡（minMember=%d × %d 卡/Pod，共 %d 个 Pod），集群空闲 %d 张",
				j.Name, need, minMember, gpuPerPod, j.Replicas, free)
			if gap > 0 {
				concl += fmt.Sprintf("，缺 %d 张", gap)
			} else {
				// 集群空闲够、却仍 Unschedulable，只有一种解释：空闲卡和 Pod 的节点/可用区约束对不上。
				// 不能只丢一句「集群空闲 5 张」让人自己怀疑数据（第三轮 D5 的口径问题）。
				concl += "（全局够，但空闲卡落不到这个 Pod 允许的节点/可用区上，详见候选节点）"
			}
			if j.Pending > 0 {
				concl += fmt.Sprintf("；当前 %d 个 Pod 已运行、%d 个待放置", j.Running, j.Pending)
			}
			concl += fmt.Sprintf("；队列 %s（已分配 %d 张）", j.Queue, queueAllocated(s, j.Queue))
			a.events.add(Event{
				Time: time.Now(), Level: "warn", Kind: "podgroup", Subject: j.Name,
				Message: concl,
				Meta:    fmt.Sprintf("PodGroup condition reason=%s · 原文：%s · 队列 %s", c.Reason, c.Message, j.Queue),
				Source:  "volcano-condition",
			})
		}
	}

	// 队列 / 节点 / Workload 的 diff 不再写事件（只留任务事件）：
	//   队列状态与分配量 → 「操作记录」记人做了什么，队列页看当前值；
	//   节点卡位 8→7     → 「节点与卡位」页本来就是给这个用的；
	//   Workload 准入    → 作业行已有 reason + 「任务详情」里的 evidence。
	// 留着它们的 setState 只会白算一遍，所以整段删掉；setState 仍被上面的 job/podgroup 用着。
}

// ingestKubeEvents 把 volcano / podgroup 相关的原生事件并入时间线。
func (a *App) ingestKubeEvents(ctx context.Context) {
	list, err := a.cluster.cs.CoreV1().Events("").List(ctx, metav1ListAll)
	if err != nil {
		return
	}

	// 第三轮 D11：抢占/回收在 k8s 里是**逐 Pod** 的（"Pod is evicted, because of preempt"），
	// 8 条单点事件拼不出「谁抢谁、释放多少」。这里按「受害作业」聚合，释放卡数由受害 Pod 的
	// GPU 请求求和（这部分是准确的），触发方只能按「同一时间窗 + 更高优先级 + 待调度」推断，必须标注。
	snap, _, _ := a.current()
	type victimGroup struct {
		job    string
		reason string
		pods   map[string]bool
		gpu    int64
		first  time.Time
	}
	groups := map[string]*victimGroup{}

	for _, ev := range list.Items {
		kind := ev.InvolvedObject.Kind
		comp := ev.Source.Component
		if kind != "PodGroup" && kind != "Job" && kind != "Pod" && !strings.Contains(comp, "volcano") {
			continue
		}
		if kind == "Pod" && (strings.Contains(ev.Message, "because of preempt") || strings.Contains(ev.Message, "because of reclaim")) {
			mode := "preempt"
			if strings.Contains(ev.Message, "because of reclaim") {
				mode = "reclaim"
			}
			job := jobNameFromPod(ev.InvolvedObject.Name)
			key := job + "|" + mode
			g := groups[key]
			if g == nil {
				g = &victimGroup{job: job, reason: mode, pods: map[string]bool{}, first: eventTime(ev)}
				groups[key] = g
			}
			g.pods[ev.InvolvedObject.Name] = true
			g.gpu += gpuOfPod(snap, ev.InvolvedObject.Name, job)
			continue
		}
		lv := "info"
		// 逐 Pod 的流水不是"任务事件"：Volcano 给每个 Pod 都发一条 SuccessfulCreate
		// （"Created pod: trrain-test-2-clsw7"），8 个 Pod 就是 8 条，只说明"作业在被创建"，
		// 不说明"为什么没跑起来"。同理 SuccessfulDelete / DeclaredFinished 也不进。
		if perPodNoise(ev.Reason, ev.Message) {
			continue
		}
		// Kueue 抢占作业时会给 Job 发一条 Stopped/Preempted（英文原文）。
		// 同一次抢占已经由 Workload 条件派生的 kueue-condition 事件讲过一遍（中文、带 preemptor），
		// 这里再留一条只会让时间线上出现「一遍中文一遍英文」的双份记录。
		if ev.Reason == "Stopped" && strings.Contains(ev.Message, "Preempted to accommodate") {
			continue
		}
		switch {
		case strings.Contains(ev.Reason, "Unschedulable"):
			lv = "warn"
		case strings.Contains(ev.Reason, "Preempt"), strings.Contains(ev.Reason, "Evict"), strings.Contains(ev.Reason, "Failed"):
			lv = "err"
		case strings.Contains(ev.Reason, "Scheduled"), strings.Contains(ev.Reason, "Created"):
			lv = "ok"
		}
		meta := fmt.Sprintf("%s/%s · reason=%s · source=%s · 原文：%s", kind, ev.InvolvedObject.Name, ev.Reason, comp, oneLine(ev.Message))
		msg, ok := zhKubeEvent(kind, ev.Reason, ev.Message)
		if !ok {
			// 没有把握翻译的就不硬翻，保留原文但仍然加上中文主语，避免整屏英文
			msg = fmt.Sprintf("<b>%s</b> %s（%s）", ev.InvolvedObject.Name, ev.Message, ev.Reason)
		}
		// 时间线只显示 msg，不显示 subject：翻译后的句子必须自带作业名，
		// 否则会看到「容器已启动（Admitted by clusterQueue cq-dept-b）」这种不知道在说谁的句子。
		if !strings.Contains(msg, ev.InvolvedObject.Name) {
			msg = fmt.Sprintf("<b>%s</b> %s", ev.InvolvedObject.Name, msg)
		}
		a.events.add(Event{
			ID:      "k8s-" + string(ev.UID),
			Time:    eventTime(ev),
			Level:   lv,
			Kind:    strings.ToLower(kind),
			Subject: ev.InvolvedObject.Name,
			Message: msg,
			Meta:    meta,
			Source:  "k8s-event",
		})
	}

	now := time.Now()
	for _, g := range groups {
		verb := "抢占"
		if g.reason == "reclaim" {
			verb = "回收"
		}
		msg := fmt.Sprintf("<b>%s</b> 被 Volcano %s：驱逐 %d 个 Pod，释放 %d 张卡", g.job, verb, len(g.pods), g.gpu)
		meta := fmt.Sprintf("mode=%s · 受害 Pod：%s · 释放卡数按 Pod 的 GPU 请求求和（准确）", g.reason, strings.Join(sortedKeys(g.pods), ","))
		if by, how := preemptor(snap, g.job); by != "" {
			msg += fmt.Sprintf("；触发方（推断）：%s", by)
			meta += " · " + how
		}
		a.events.add(Event{
			ID:      fmt.Sprintf("agg-%s-%s-%d", g.reason, g.job, g.first.Unix()),
			Time:    now,
			Level:   "err",
			Kind:    "job",
			Subject: g.job,
			Message: msg,
			Meta:    meta,
			Source:  "k8s-event",
		})
	}
}

// perPodNoise 判断一条原生事件是不是"逐 Pod 的流水"，是就不进时间线。
// 两类典型噪声：
//   - Volcano 的 SuccessfulCreate/Delete：每个 Pod 一条（"Created pod: x-worker-3"）
//   - Kueue 的 Workload 结束通知：作业状态 diff 已经会说"Completed"，这条只是重复
func perPodNoise(reason, message string) bool {
	switch reason {
	case "SuccessfulCreate", "SuccessfulDelete":
		return true
	}
	low := strings.ToLower(message)
	if strings.Contains(low, "created pod:") || strings.Contains(low, "deleted pod:") {
		return true
	}
	if strings.Contains(low, "is declared finished") || strings.Contains(low, "declared finished") {
		return true
	}
	return false
}

// jobNameFromPod 从 Pod 名反推作业名：Volcano 的 Pod 名是 <job>-<task>-<idx>。
// zhKubeEvent 把 k8s 原生事件的英文原文翻成中文结论。
//
// 为什么要做这层：事件页 131 条里 101 条是 k8s 原文（"Successfully assigned ... to ..."、
// "0/3 nodes are available: 3 Insufficient nvidia.com/gpu"），评审看两屏就放弃了。
// 但这些原文也不能丢——它是现场唯一能拿去 kubectl 对照的东西，所以中文进正文、原文进 meta。
// 只翻译有把握的那几类（调度、失败原因、容器生命周期），剩下的照旧保留原文并补一句中文语境。
func zhKubeEvent(kind, reason, message string) (string, bool) {
	low := strings.ToLower(message)
	switch {
	case kind == "PodGroup":
		// PodGroup 的事件是"这个作业的 gang 现在怎么样"，主语必须是作业，不能是 "Pod"。
		// 原文形如 "PodGroup 未就绪, 8 minAvailable" / "8/8 tasks in gang unschedulable: ..."，
		// 交给 zhScheduleWhy 做词表替换后拼成一句人话；作业名由调用方（Event.Subject）带上。
		return "gang 状态：" + zhScheduleWhy(message), true

	case strings.Contains(reason, "Scheduled") && strings.Contains(low, "successfully assigned"):
		// "Successfully assigned gpu-pool/x-worker-0 to k3s-server"
		if i := strings.LastIndex(message, " to "); i > 0 {
			target := strings.TrimSpace(message[i+4:])
			return "<b>" + shortPod(message) + "</b> 已由调度器绑定到节点 <b>" + target + "</b>", true
		}

	case strings.Contains(reason, "FailedScheduling") || strings.Contains(reason, "Unschedulable"):
		return "<b>" + shortPod(message) + "</b> 调度失败：" + zhScheduleWhy(message), true

	case strings.Contains(reason, "Started"):
		if c := containerOf(message); c != "" {
			return "容器 <b>" + c + "</b> 已启动（Pod " + shortPod(message) + "）", true
		}
		return "容器已启动（" + strings.TrimSuffix(message, ".") + "）", true

	case strings.Contains(reason, "Created"):
		if c := containerOf(message); c != "" {
			return "已创建容器 <b>" + c + "</b>（Pod " + shortPod(message) + "）", true
		}

	case strings.Contains(reason, "Pulled"):
		return "镜像拉取完成：" + imageOf(message), true

	case strings.Contains(reason, "Pulling"):
		return "开始拉取镜像：" + imageOf(message), true

	case strings.Contains(reason, "Killing"), strings.Contains(reason, "Preempting"):
		return "<b>" + shortPod(message) + "</b> 收到停止指令：" + zhKillReason(message), true

	case strings.Contains(reason, "BackOff"), strings.Contains(reason, "Failed"):
		return "<b>" + shortPod(message) + "</b> 启动/运行失败：" + zhBackoff(message), true
	}
	return "", false
}

// shortPod 从 k8s 事件原文里抠出 Pod 名：原文多数形如 "Pod sandbox changed, ..." 或
// "Successfully assigned <ns>/<pod> to <node>"，抠不出来就退回整句。
func shortPod(message string) string {
	if i := strings.Index(message, "assigned "); i >= 0 {
		rest := message[i+len("assigned "):]
		if j := strings.Index(rest, " to "); j > 0 {
			s := rest[:j]
			if k := strings.LastIndex(s, "/"); k >= 0 {
				return s[k+1:]
			}
			return s
		}
	}
	for _, p := range strings.Fields(message) {
		if strings.Contains(p, "-") && (strings.Contains(p, "worker") || strings.Contains(p, "-0") || strings.HasSuffix(p, "-1")) {
			return strings.Trim(p, ",.:;")
		}
	}
	return "Pod"
}

// containerOf 从 "Created container worker" / "Started container worker" 里取容器名
func containerOf(message string) string {
	if i := strings.Index(message, "container "); i >= 0 {
		s := message[i+len("container "):]
		s = strings.TrimSuffix(strings.TrimSpace(s), ".")
		if !strings.Contains(s, " ") {
			return s
		}
	}
	return ""
}

func imageOf(message string) string {
	if i := strings.Index(message, `image "`); i >= 0 {
		s := message[i+len(`image "`):]
		if j := strings.Index(s, `"`); j > 0 {
			return s[:j]
		}
	}
	return "—"
}

// zhScheduleWhy 把 k8s 的调度失败原因（"0/3 nodes are available: 3 Insufficient nvidia.com/gpu,
// 1 node(s) had untolerated taint"）翻成人话，未知片段原样保留。
func zhScheduleWhy(message string) string {
	out := message
	repl := [][2]string{
		{"Insufficient nvidia.com/gpu", "GPU 卡数不够"},
		{"Insufficient cpu", "CPU 不够"},
		{"Insufficient memory", "内存不够"},
		// PodGroup condition 的原文（Volcano 自己写的英文短句），直接翻成人话：
		{"pod group is ready", "整组已就绪"},
		{"pod group is not ready", "整组还没凑齐"},
		{"PodGroup 未就绪", "整组还没凑齐"},
		{" minAvailable", " 个 Pod 需同时就绪"},
		{"resource in cluster is overused", "集群资源已被占满"},
		{"Releasing", "正在释放"},
		{"node(s) didn't match Pod's node affinity/selector", "节点不满足 nodeSelector / 亲和规则"},
		{"node(s) had untolerated taint", "节点带不可容忍的污点"},
		{"node(s) were unschedulable", "节点被标记为不可调度"},
		{"node(s) didn't match pod anti-affinity rules", "不满足反亲和规则"},
		{"nodes are available", "可用节点情况"},
		{"once resource is released and minAvailable is satisfied", "等资源释放且 gang 满足即可"},
		{"can possibly be assigned to", "有希望放到"},
		{"in gang unschedulable", "个任务整组放不下"},
		{"Pipelined", "流水线等待"},
		{"Unschedulable", "放不下"},
		{"Pending", "待放置"},
	}
	for _, r := range repl {
		out = strings.ReplaceAll(out, r[0], r[1])
	}
	if i := strings.LastIndex(out, ":"); i >= 0 {
		out = strings.TrimSpace(out[i+1:])
	}
	return strings.TrimSuffix(out, ".")
}

func zhKillReason(message string) string {
	switch {
	case strings.Contains(message, "because of preempt"):
		return "被更高优先级的作业抢占"
	case strings.Contains(message, "because of reclaim"):
		return "出借队列要回收自己的配额"
	case strings.Contains(message, "Container failed"):
		return "容器异常退出后重建"
	}
	return "驱逐或重建"
}

func zhBackoff(message string) string {
	if i := strings.LastIndex(message, ":"); i >= 0 {
		return strings.TrimSpace(message[i+1:])
	}
	return strings.TrimSuffix(message, ".")
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func jobNameFromPod(pod string) string {
	if i := strings.LastIndex(pod, "-"); i > 0 {
		return pod[:i]
	}
	return pod
}

// gpuOfPod 取一个 Pod 占几张卡：优先用快照里的实算值，其次用该作业的 gpuPerPod，取不到按 1 张算
// （meta 里已说明「释放卡数按 Pod 的 GPU 请求求和」）。
func gpuOfPod(s *snapshot, pod, job string) int64 {
	if s == nil {
		return 1
	}
	for _, p := range s.Pods {
		if p.Name == pod && p.GPU > 0 {
			return p.GPU
		}
	}
	if j, ok := findJob(s, "gpu-pool", job); ok && j.GPUPerPod > 0 {
		return j.GPUPerPod
	}
	return 1
}

// preemptor 推断「谁抢了谁」：取当前 Pending 且优先级最高的作业。
// K8s/Volcano 都不记录 preemptor 与 victim 的对应关系，所以这里只能给出推断，返回的第二个值就是依据。
func preemptor(s *snapshot, victim string) (string, string) {
	if s == nil {
		return "", ""
	}
	var best *jobInfo
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.Name == victim || j.Phase == "Running" {
			continue
		}
		if j.Priority > 0 && (best == nil || j.Priority > best.Priority) {
			best = j
		}
	}
	if best == nil {
		return "", ""
	}
	return fmt.Sprintf("%s（priority=%d，queue=%s）", best.Name, best.Priority, best.Queue),
		"推断依据：该作业仍在排队且优先级高于受害方；Cluster 不记录 preemptor→victim 的对应字段"
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func queueAllocated(s *snapshot, name string) int64 {
	if s == nil {
		return 0
	}
	if q, ok := findQueue(s, name); ok {
		return q.Allocated
	}
	return 0
}

// eventTime 取一个「真实发生过」的时间。
//
// 坑：新版事件走 eventTime（microtime），firstTimestamp/lastTimestamp 留空；
// 早期版本只读 lastTimestamp，取到零值后被格式化成 "1/1/1 08:05:43" 挂在时间线上。
// 顺序按可靠性递减：lastTimestamp → firstTimestamp → eventTime → creationTimestamp。
func eventTime(ev corev1.Event) time.Time {
	for _, t := range []time.Time{
		ev.LastTimestamp.Time,
		ev.FirstTimestamp.Time,
		ev.EventTime.Time,
		ev.CreationTimestamp.Time,
	} {
		if !t.IsZero() && t.Year() > 1970 {
			return t
		}
	}
	return time.Now()
}

// splitQueueSig / orDash 是队列 diff 时代的解析工具，队列事件已不再进时间线，随之删掉。
