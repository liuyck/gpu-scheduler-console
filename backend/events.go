package main

import (
	"context"
	"fmt"
	"sort"
	"strconv"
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
	// slotText 记每个 PodGroup 最近一次「落地时占了哪几张卡」的文案。
	// 用途只有一个：整组结束/失败时 Pod 已经没了、注解也清了，但事件正文仍要能说出回收的是哪几张卡——
	// 拿上一次落地时的真实卡位来写，而不是含糊成「回收 8 张卡」。
	slotText map[string]string
	// seq 只用来生成唯一 ID。不能拿时间戳当唯一性来源：Windows 上 time.Now() 的
	// 分辨率粗糙（同一次快照里连发两条常拿到相同纳秒值），Subject 又相同，ID 就会撞，
	// 第二条被 seen 挡掉——表现成「同一轮的两条事件只剩一条」。
	seq int64
}

func newEventStore() *eventStore {
	return &eventStore{seen: map[string]bool{}, state: map[string]string{}, slotText: map[string]string{}}
}

// setSlotText / getSlotText 是「落地卡位」的旁路缓存（见 eventStore.slotText）。
func (e *eventStore) setSlotText(key, val string) {
	if val == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.slotText[key] = val
}

func (e *eventStore) getSlotText(key string) string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.slotText[key]
}

// getState 只读地看一眼 state（用于"上次是否已经处理过"这类判断，不推进状态）。
func (e *eventStore) getState(key string) (string, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	v, ok := e.state[key]
	return v, ok
}

// jobScoped 决定一条事件要不要进时间线：**只留任务（作业）自己的事件**。
//
// 起因：事件页被节点卡位变化、逐 Pod 的调度流水（Successfully assigned ... to ...）、
// Job 的 Completed/Failed、队列 allocated 数字跳动塞满，真正要看的"这个 PodGroup 为什么没落地"
// 反而翻不到。现在只保留一类：
//
//	podgroup —— PodGroup 的相位变化（Inqueue/Running）、gang 无法满足（Volcano 的 Unschedulable）、
//	            PodGroup 被抢占/回收、以及 PodGroup 对象自己的 k8s 事件
//
// Job 的状态变化（Created/Completed/Failed、suspend 翻转）和 Pod 的状态变化（绑定到节点、容器
// 启停、被驱逐）一律不进：那是作业对象与 Pod 生命周期的事，作业行已有状态与原因，
// 逐 Pod 流水属于 kubectl describe。过滤放在 add() 入口而不是展示层，环形缓冲里也不再存这些，
// 翻页/计数不会被稀释。
func jobScoped(kind string) bool {
	return kind == "podgroup"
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
		e.seq++
		ev.ID = fmt.Sprintf("%d-%d-%s", time.Now().UnixNano(), e.seq, ev.Subject)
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

// jobCards 返回这个 PodGroup 占/需几张卡。
// 优先用真实 Pod 请求求和（GPUTotal）——Pod 是唯一真的在占卡的对象；
// Pod 还没出现（等准入、等 gang）时退回 minMember/副本数 × 单 Pod 卡数，
// 否则「进入队列」那条事件会写成「需 0 张卡」。
func jobCards(j jobInfo) int64 {
	if j.GPUTotal > 0 {
		return j.GPUTotal
	}
	n := j.MinMember
	if n <= 0 {
		n = j.Replicas
	}
	if n <= 0 {
		return 0
	}
	if j.GPUPerPod > 0 {
		return n * j.GPUPerPod
	}
	return n
}

// ---------------------------------------------------------------- 卡位落点

// slotRangeText 把一组 1 基卡位号压成「#4-#5」「#1-#2、#6」这种写法，
// 与原型事件里的排版一致（`绑定至 gpu-node-01 卡位 #4-#5`）。
func slotRangeText(idx []int) string {
	if len(idx) == 0 {
		return ""
	}
	sort.Ints(idx)
	var parts []string
	start, prev := idx[0], idx[0]
	flush := func() {
		if start == prev {
			parts = append(parts, fmt.Sprintf("#%d", start))
		} else {
			parts = append(parts, fmt.Sprintf("#%d-#%d", start, prev))
		}
	}
	for _, v := range idx[1:] {
		if v == prev+1 {
			prev = v
			continue
		}
		flush()
		start, prev = v, v
	}
	flush()
	return strings.Join(parts, "、")
}

// jsimPodName 取注解里的 "ns/pod" 的 pod 段：alloc 注解按 ns/pod 记，而 jobInfo.Pods 只存 Pod 名。
func jobPodName(key string) string {
	if i := strings.LastIndexByte(key, '/'); i >= 0 && i < len(key)-1 {
		return key[i+1:]
	}
	return key
}

// jobSlotText 写出这个作业**实际占到的卡位**，形如
//
//	gpu-node-01 卡位 #1-#4、gpu-node-02 卡位 #1-#4
//
// 数据源和卡位图完全一致：节点注解 gpu-pool.fake/alloc（kubelet PodResources 的真实 deviceID，
// 由 fake-gpu 代理写回）。
//
// 第二个返回值 exact 表示**这份卡位号是不是真值**：注解还没跟上（代理 5s 一轮）时只能按 Pod
// 顺序占位兜底，兜底能保证"不漏格"，但格号是算出来的、不是 kubelet 分配的，所以 exact=false。
// 调用方必须区别对待——事件里绝不把兜底结果写成卡位号（那是在编数据），只写节点，
// 等真值到了再补一条"卡位落定"。
func jobSlotText(s *snapshot, j jobInfo) (text string, exact bool) {
	if s == nil || len(j.Pods) == 0 {
		return "", false
	}
	owned := make(map[string]bool, len(j.Pods))
	for _, p := range j.Pods {
		owned[p] = true
	}

	// 本作业在各节点上的 Pod（用于兜底占位）：节点 → Pod 名
	podsByNode := map[string][]string{}
	// 作业里「该占卡的 Pod」总数：只有全部到齐，卡位文案才是完整的。
	// 之前只校验「已绑定的 Pod 都被注解覆盖」，于是 minMember 很小时（Pod 分批落地）
	// 第一批落地就判定真值、缓存半份卡位，结束时出现「回收 4 张卡（原占 2 个卡位）」。
	wantPods := 0
	for _, p := range s.Pods {
		if !owned[p.Name] || p.GPU <= 0 {
			continue
		}
		wantPods++
		if p.Node == "" {
			continue
		}
		podsByNode[p.Node] = append(podsByNode[p.Node], p.Name)
	}
	boundPods := 0
	for _, names := range podsByNode {
		boundPods += len(names)
	}
	// 分母取「声明 Pod 数」与「活着的 Pod 数」的较大者：短作业的 Pod 会陆续退出，
	// 只看活着的 Pod，剩 2 个时也会被当成「整组落齐」，卡位就少一半。
	if int(j.TargetPods) > wantPods {
		wantPods = int(j.TargetPods)
	}
	allBound := wantPods > 0 && boundPods >= wantPods

	var out []string
	exact = allBound
	for _, n := range s.Nodes {
		total := int(n.GPU)
		if total <= 0 {
			continue
		}
		alloc := parseAllocAnnotation(n.Annotations[allocAnnotationKey])
		used := make([]string, total)
		covered := map[string]bool{}
		var mine []int
		for idx, key := range alloc {
			if idx < 0 || idx >= total {
				continue
			}
			used[idx] = key
			name := jobPodName(key)
			covered[name] = true
			if owned[name] {
				mine = append(mine, idx+1)
			}
		}
		// 注解缺这一格的 Pod：顺序占位补上（与 api.go 的 nodeViews 同规则）。
		// 这条路径一旦走到，卡位号就不再是 kubelet 的事实，只用于保证画面不漏格 —— 标记 exact=false。
		for _, name := range podsByNode[n.Name] {
			if covered[name] {
				continue
			}
			exact = false
			want := int64(1) // 演示里每 Pod 一张卡；多卡 Pod 也按格数补齐
			for _, p := range s.Pods {
				if p.Name == name && p.Node == n.Name && p.GPU > want {
					want = p.GPU
				}
			}
			for idx := 0; idx < total && want > 0; idx++ {
				if used[idx] != "" {
					continue
				}
				used[idx] = n.Name + "/" + name
				mine = append(mine, idx+1)
				want--
			}
			covered[name] = true
		}
		if len(mine) == 0 {
			continue
		}
		out = append(out, n.Name+" 卡位 "+slotRangeText(mine))
	}
	return strings.Join(out, "、"), exact
}

// rememberConfirmed 记下「已确认的卡位」，只留格数更多的那一版：
// 短作业的 Pod 会陆续退出，卡位数不该跟着缩水。
func (a *App) rememberConfirmed(j jobInfo, pgName, conf string) {
	if conf == "" {
		return
	}
	key := "confirmed/" + j.Namespace + "/" + pgName
	if old, ok := a.events.getState(key); ok && old != "" && slotTextCards(old) >= slotTextCards(conf) {
		return
	}
	a.events.setState(key, conf)
}

// jobSlotTextConfirmed 只认「节点注解里 kubelet 已经认账」的格号，绝不顺序兜底。
// 用在分批落地阶段：整组还没落齐，但已经落地的那几张卡是哪几格，仍然要写出来。
func jobSlotTextConfirmed(s *snapshot, j jobInfo) string {
	if s == nil || len(j.Pods) == 0 {
		return ""
	}
	owned := make(map[string]bool, len(j.Pods))
	for _, p := range j.Pods {
		owned[p] = true
	}
	var out []string
	for _, n := range s.Nodes {
		total := int(n.GPU)
		if total <= 0 {
			continue
		}
		alloc := parseAllocAnnotation(n.Annotations[allocAnnotationKey])
		var mine []int
		for idx, key := range alloc {
			if idx < 0 || idx >= total {
				continue
			}
			if owned[jobPodName(key)] {
				mine = append(mine, idx+1)
			}
		}
		if len(mine) == 0 {
			continue
		}
		out = append(out, n.Name+" 卡位 "+slotRangeText(mine))
	}
	return strings.Join(out, "、")
}

// slotTextCards 数出卡位文案里一共几张卡（`#1` 算 1 张，`#3-#5` 算 3 张）。
// 「回收 N 张卡（原占 X）」里的 N 和后面的卡位必须来自同一个数，
// 否则会出现「回收 4 张卡（原占 2 个卡位）」这种自相矛盾的句子。
func slotTextCards(text string) int64 {
	var n int64
	for i := 0; i < len(text); i++ {
		if text[i] != '#' {
			continue
		}
		j := i + 1
		start := 0
		for j < len(text) && text[j] >= '0' && text[j] <= '9' {
			start = start*10 + int(text[j]-'0')
			j++
		}
		if start == 0 {
			continue
		}
		end := start
		if j < len(text) && text[j] == '-' {
			j++
			end = 0
			for j < len(text) && text[j] >= '0' && text[j] <= '9' {
				end = end*10 + int(text[j]-'0')
				j++
			}
			if end < start {
				end = start
			}
		}
		n += int64(end - start + 1)
		i = j - 1
	}
	return n
}

// jobLandedCards 返回「已经真的绑到节点上」的卡数（不含还没落地的 Pod）。
// 事件里说「占用 N 张卡」时，N 以前取的是作业请求总量，Pod 分批落地时会虚高，
// 于是出现「占用 4 张卡」但只有 2 个卡位；这一版把「已落地」和「共需」分开写。
func jobLandedCards(s *snapshot, j jobInfo) int64 {
	if s == nil {
		return 0
	}
	owned := make(map[string]bool, len(j.Pods))
	for _, p := range j.Pods {
		owned[p] = true
	}
	var n int64
	for _, p := range s.Pods {
		if owned[p.Name] && p.Node != "" && p.GPU > 0 {
			n += p.GPU
		}
	}
	return n
}

// rememberLanded 单调记录「这个作业最多落地过几张卡」。
func (a *App) rememberLanded(s *snapshot, j jobInfo, pgName string, landed int64) {
	if landed <= 0 {
		return
	}
	prev := int64(0)
	if v, ok := a.events.getState("landed/" + j.Namespace + "/" + pgName); ok && v != "" {
		prev, _ = strconv.ParseInt(v, 10, 64)
	}
	if landed > prev {
		a.events.setState("landed/"+j.Namespace+"/"+pgName, strconv.FormatInt(landed, 10))
	}
}

// landedCards 取「这个作业真实落地过的最大卡数」：优先看当前快照，
// 快照里 Pod 已经删了（作业结束）就回落到运行期间记下的落地量。
func (a *App) landedCards(s *snapshot, j jobInfo, pgName string) int64 {
	n := jobLandedCards(s, j)
	if v, ok := a.events.getState("landed/" + j.Namespace + "/" + pgName); ok && v != "" {
		if m, err := strconv.ParseInt(v, 10, 64); err == nil && m > n {
			n = m
		}
	}
	return n
}

// jobNodeNames 取这个作业落在哪些节点：优先用 jobInfo.NodeNames，缺了就按 Pod 的 nodeName 反推
// （去重 + 排序，保证事件文案稳定）。两者都拿不到时返回空切片——调用方不能写出「绑定至 ，」这种残句。
func jobNodeNames(s *snapshot, j jobInfo) []string {
	if len(j.NodeNames) > 0 {
		return j.NodeNames
	}
	if s == nil || len(j.Pods) == 0 {
		return nil
	}
	owned := make(map[string]bool, len(j.Pods))
	for _, p := range j.Pods {
		owned[p] = true
	}
	seen := map[string]bool{}
	var out []string
	for _, p := range s.Pods {
		if p.Node == "" || !owned[p.Name] || seen[p.Node] {
			continue
		}
		seen[p.Node] = true
		out = append(out, p.Node)
	}
	sort.Strings(out)
	return out
}

// queueBorrowNote 给事件补一句借用情况，对齐原型里 `queue=dept-c · 未借用` 的写法：
// 队列占用超过自身 nominal 配额就是借用（超额部分），否则未借用。
func queueBorrowNote(s *snapshot, name string) string {
	if s == nil || name == "" {
		return ""
	}
	for _, q := range s.Queues {
		if q.Name != name {
			continue
		}
		if q.Capability > 0 && q.Allocated > q.Capability {
			return fmt.Sprintf("借用 %d 张", q.Allocated-q.Capability)
		}
		return "未借用"
	}
	return ""
}

// ---------------------------------------------------------------- 快照 diff

// diff 把两次快照之间的变化翻译成调度事件。
// 背景：Volcano 并没有「事件流 API」，它只写对象 status 与少量 k8s Event，
// 所以控制台必须自己做状态差分，这一点在 docs/02 里作为原型诊断结论写清楚。
func (a *App) diff(s *snapshot) {
	// 调度事件只围绕 PodGroup：读 PodGroup.status.phase 的相位变化。
	//
	// 为什么不看作业的 Phase：batch Job 的 Phase 是「作业对象状态」（suspend / Completed / Failed），
	// 那是作业本身的生命周期，不是调度结论；把「作业已完成」当调度事件上报，等于把两层混在一起。
	// PodGroup 才是调度层的账本：Inqueue = 等 gang，Running = 整组落地。
	for _, j := range s.Jobs {
		if j.Orphan {
			continue
		}
		pg := j.PodGroupPhase
		if pg == "" {
			continue
		}
		pgName := j.PodGroup
		if pgName == "" {
			pgName = j.Name
		}
		key := "pgphase/" + j.Namespace + "/" + pgName
		old, ok := a.events.setState(key, pg)
		if !ok {
			// 第一次见到这个 PodGroup。两种情况要分开：
			//   存量作业（进程起来之前就存在）→ 不补记历史，否则重启一次就刷一屏旧事件；
			//   新建作业            → 必须记。Inqueue 与 Running 在两次快照（2s）之间就走完的短作业
			//                         很常见，只记「第一次观测」等于这条作业在时间线上不存在。
			if j.CreatedAt.IsZero() || j.CreatedAt.Before(a.startedAt) {
				continue
			}
			old = ""
		} else if old == pg {
			continue
		}
		lv := "warn"
		msg := fmt.Sprintf("<b>%s</b> PodGroup 相位 %s → %s", j.Name, old, pg)
		if old == "" {
			msg = fmt.Sprintf("<b>%s</b> PodGroup 相位 %s", j.Name, pg)
		}
		cards := jobCards(j)
		meta := fmt.Sprintf("PodGroup %s · queue=%s · minMember=%d · %d 卡/Pod · 合计 %d 张卡", pgName, j.Queue, j.MinMember, j.GPUPerPod, cards)
		// 「占了哪几张卡」是调度事件里最该说清的一件事：只说「8 张卡」读者还得自己去卡位图上数。
		// 卡位文案落地时算一次并缓存，整组结束时用上一次的真实卡位写「回收」。
		//
		// 只有 exact（注解里有 kubelet 认账的 deviceID）才写卡位号。注解晚到 3–5 秒是常态，
		// 那一刻先只写节点、把 PodGroup 记成"等卡位真值"，等注解到齐再补一条「卡位落定」——
		// 绝不把顺序兜底算出来的格号塞进事件，那是在编数据。
		slots, exact := jobSlotText(s, j)
		switch pg {
		case "Running":
			lv = "ok"
			// 正文对齐原型写法：`at4 绑定至 gpu-node-01 卡位 #1-#4、gpu-node-02 卡位 #1-#4，占用 8 张卡`
			if slots != "" && exact {
				msg = fmt.Sprintf("<b>%s</b> 绑定至 %s，占用 %d 张卡", j.Name, slots, cards)
				a.events.setSlotText(key, slots)
				a.events.setState("slotpending/"+j.Namespace+"/"+pgName, "")
			} else {
				// 卡位还没到真值：只报节点（数据来自 Pod 的 nodeName），绝不写兜底算出来的格号。
				// 卡数也分开写：Pod 分批落地时（minMember 小于 Pod 数量），请求总量会虚高，
				// 写成「占用 4 张卡」而实际只落了 2 张，读事件的人会以为卡位漏了。
				landed := jobLandedCards(s, j)
				nodes := jobNodeNames(s, j)
				// 卡位仍然要写：只写 kubelet 已认账的格号（不兜底），并标明整组还没齐。
				confirmed := jobSlotTextConfirmed(s, j)
				a.rememberConfirmed(j, pgName, confirmed)
				tail := fmt.Sprintf("已落地 %d 张 / 共需 %d 张", landed, cards)
				if confirmed != "" {
					tail += "，已确认卡位 " + confirmed
				}
				if len(nodes) > 0 {
					msg = fmt.Sprintf("<b>%s</b> 绑定至 %s，%s", j.Name, strings.Join(nodes, "、"), tail)
				} else {
					msg = fmt.Sprintf("<b>%s</b> 整组落地中：%s", j.Name, tail)
				}
				// 落地量记进状态：作业结束时 Pod 可能已经删了，那时仍要有真值可报。
				a.rememberLanded(s, j, pgName, landed)
				a.events.setState("slotpending/"+j.Namespace+"/"+pgName, pg)
			}
			if exact && slots != "" {
				meta = fmt.Sprintf("queue=%s · 占用 %d 张卡", j.Queue, cards)
			} else {
				// meta 里的卡数同样用「已落地」，别让正文说 2 张、meta 说 4 张。
				meta = fmt.Sprintf("queue=%s · 已落地 %d 张 / 共需 %d 张", j.Queue, jobLandedCards(s, j), cards)
			}
			if note := queueBorrowNote(s, j.Queue); note != "" {
				meta += " · " + note
			}
			if len(j.NodeNames) > 0 {
				meta += " · 节点 " + strings.Join(j.NodeNames, ",")
			}
		case "Inqueue":
			msg = fmt.Sprintf("<b>%s</b> 进入队列：需 %d 张卡，等 gang 满足与卡位空出", j.Name, cards)
			meta = fmt.Sprintf("queue=%s · 需 %d 张卡", j.Queue, cards)
			if note := queueBorrowNote(s, j.Queue); note != "" {
				meta += " · " + note
			}
		case "Completed", "Succeeded":
			lv = "ok"
			if last := a.events.getSlotText(key); last != "" {
				// 卡数与卡位同源：用缓存里真实占过的格数，而不是作业请求总量。
				cards = slotTextCards(last)
				msg = fmt.Sprintf("<b>%s</b> 整组结束，回收 %d 张卡（原占 %s）", j.Name, cards, last)
			} else if conf, ok := a.events.getState("confirmed/" + j.Namespace + "/" + pgName); ok && conf != "" {
				// 从没凑齐过整组：卡位照旧要写，但只写已确认的那几格，卡数也按它们算。
				cards = slotTextCards(conf)
				msg = fmt.Sprintf("<b>%s</b> 整组结束，回收 %d 张卡（原占已确认卡位 %s）", j.Name, cards, conf)
			} else {
				// 完全没有卡位真值：只报真实落地过的卡数，不报请求总量。
				if landed := a.landedCards(s, j, pgName); landed > 0 && landed < cards {
					cards = landed
				}
				msg = fmt.Sprintf("<b>%s</b> 整组结束，回收 %d 张卡", j.Name, cards)
			}
			meta = fmt.Sprintf("queue=%s · 回收 %d 张卡", j.Queue, cards)
		case "Failed", "Aborted":
			lv = "err"
			if last := a.events.getSlotText(key); last != "" {
				cards = slotTextCards(last)
				msg = fmt.Sprintf("<b>%s</b> 以失败结束，回收 %d 张卡（原占 %s）", j.Name, cards, last)
			} else if conf, ok := a.events.getState("confirmed/" + j.Namespace + "/" + pgName); ok && conf != "" {
				cards = slotTextCards(conf)
				msg = fmt.Sprintf("<b>%s</b> 以失败结束，回收 %d 张卡（原占已确认卡位 %s）", j.Name, cards, conf)
			} else {
				if landed := a.landedCards(s, j, pgName); landed > 0 && landed < cards {
					cards = landed
				}
				msg = fmt.Sprintf("<b>%s</b> 以失败结束，回收 %d 张卡", j.Name, cards)
			}
			meta = fmt.Sprintf("queue=%s · 回收 %d 张卡", j.Queue, cards)
		}
		a.events.add(Event{Time: time.Now(), Level: lv, Kind: "podgroup", Subject: j.Name, Message: msg, Meta: meta, Source: "podgroup-diff"})
	}

	// 卡位落定：落地那一刻注解还没写回（fake-gpu 代理 5s 一轮），事件只能先写节点。
	// 这里在真值到齐后补一条，把"占的是哪几张卡"补齐。
	// 为什么不改写上一条：事件是时间线上的历史事实，篡改历史比晚一条更糟；
	// 而"先给结论、后补细节"正好符合现场排障的阅读顺序。
	for _, j := range s.Jobs {
		if j.Orphan || j.PodGroupPhase != "Running" {
			continue
		}
		pgName := j.PodGroup
		if pgName == "" {
			pgName = j.Name
		}
		pendingKey := "slotpending/" + j.Namespace + "/" + pgName
		cacheKey := "pgphase/" + j.Namespace + "/" + pgName
		// 每轮都刷新「已落地卡数」：相位不变时不会发事件，但结束时要用这个真值报回收。
		// 只增不减：短作业的 Pod 会陆续 Succeeded 退出，落地量不该因为 Pod 消失而缩水。
		a.rememberLanded(s, j, pgName, jobLandedCards(s, j))
		slots, exact := jobSlotText(s, j)
		if slots == "" || !exact {
			// 整组还没落齐：卡位不写进「卡位落定」，但已确认的格号要持续缓存，
			// 这样作业结束时仍能写出「原占已确认卡位 …」。
			conf := jobSlotTextConfirmed(s, j)
			if conf != "" {
				prevCards := int64(0)
				if old, ok := a.events.getState("confirmed/" + j.Namespace + "/" + pgName); ok && old != "" {
					prevCards = slotTextCards(old)
				}
				a.rememberConfirmed(j, pgName, conf)
				// 已确认卡位变多时补一条进度：首批落地那一刻注解往往还没写回（事件里是 0 张），
				// 不补的话时间线上就缺了「到底占了哪几格」。只在真的多出新格时补，不会刷屏。
				if cards := slotTextCards(conf); cards > prevCards {
					landed := jobLandedCards(s, j)
					meta := fmt.Sprintf("queue=%s · 已落地 %d 张 / 共需 %d 张 · 卡位来自 kubelet PodResources（节点注解 %s）",
						j.Queue, landed, jobCards(j), allocAnnotationKey)
					a.events.add(Event{
						Time: time.Now(), Level: "info", Kind: "podgroup", Subject: j.Name,
						Message: fmt.Sprintf("<b>%s</b> 整组仍在落地：已落地 %d 张 / 共需 %d 张，已确认卡位 %s",
							j.Name, landed, jobCards(j), conf),
						Meta: meta, Source: "podgroup-diff",
					})
				}
			}
			continue
		}
		if v, ok := a.events.getState(pendingKey); ok && v != "" {
			a.events.setState(pendingKey, "")
			a.events.setSlotText(cacheKey, slots)
			cards := jobCards(j)
			meta := fmt.Sprintf("queue=%s · 占用 %d 张卡 · 卡位来自 kubelet PodResources（节点注解 %s）", j.Queue, cards, allocAnnotationKey)
			a.events.add(Event{
				Time: time.Now(), Level: "info", Kind: "podgroup", Subject: j.Name,
				Message: fmt.Sprintf("<b>%s</b> 卡位落定：%s，占用 %d 张卡", j.Name, slots, cards),
				Meta:    meta, Source: "podgroup-diff",
			})
			continue
		}
		// 已经报过卡位的作业，后续 Pod 陆续落地时**静默刷新**缓存：
		// 相位没变就不会有新事件，但"整组结束回收几张卡"用的是这份缓存，
		// 不刷新就会拿半份卡位去写「回收 N 张卡（原占 …）」。不额外发事件，避免时间线被刷屏。
		if old := a.events.getSlotText(cacheKey); old != "" && old != slots {
			a.events.setSlotText(cacheKey, slots)
		}
	}

	// 抢占 / 回收也要进时间线，但落点是「PodGroup 被收回」，不是「某个 Pod 被删」。
	//
	// 这一段的来源是 Workload 的 Evicted/Preempted 条件，不是 k8s Event：
	// k8s Event 一小时就过期，而「这个 PodGroup 是被抢走的」是必须长期追得到的事实——
	// 否则时间线上只剩「等配额」，读者永远看不出它曾经在跑。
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
		msg := fmt.Sprintf("<b>%s</b> 的 PodGroup 被队列 <b>%s</b> 抢占（%s）：回收 %d 张卡，PodGroup 回到 Inqueue，重新排队等配额",
			j.Name, by, preemptKindCN(j.PreemptReason), gpu)
		meta := fmt.Sprintf("来源：Workload condition Evicted=True · 原文：%s · preemptee=%s · 抢占时刻 %s",
			oneLine(j.PreemptMsg), j.Queue, j.LastPreemptAt.Local().Format("2006-01-02 15:04:05"))
		a.events.add(Event{
			Time: j.LastPreemptAt, Level: "err", Kind: "podgroup", Subject: j.Name,
			Message: msg, Meta: meta, Source: "kueue-condition",
		})
	}

	// 方案 A（2026-12-17）：这里不再自己判「为什么没跑起来」，直接采信 reason.go 的结论。
	// 只有「已准入 + Pod 真的建出来了 + 整组落不下」才是 gang 问题；被抢占、准入超时退回、
	// 还在准入队列里等配额的作业，PodGroup 上的 Unschedulable 是上一轮留下的旧账。
	// dt2 就是这么被误报的：10:08:18 被 dept-a 抢走，2 秒后「2 Releasing」那条条件被写成
	// 「gang 无法满足」，读起来像刚抢完又放不下。
	reasons := reasonsOf(s)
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
		if r, ok := reasons[j.Namespace+"/"+j.Name]; ok && gangNotApplicable(r.Code) {
			continue
		}
		// 准入都没拿到（或者 Pod 还没建出来）时，Pod 侧根本没有「等卡」这回事：
		// 此刻真相是「在 Kueue 队列里等配额 / 被退回 / 已暂停」，由抢占与退回事件负责讲。
		if !j.Admitted || len(j.Pods) == 0 {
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
			// 时间用条件自己的 lastTransitionTime：拿「发现它的那一刻」当事件时间，
			// 会让一条几分钟前的旧条件在时间线上排到抢占事件**之后**，读起来就是「刚抢完又放不下」。
			ts := c.Since
			if ts.IsZero() {
				ts = time.Now()
			}
			a.events.add(Event{
				Time: ts, Level: "warn", Kind: "podgroup", Subject: j.Name,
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

// ingestKubeEvents 把 PodGroup 相关的原生事件并入时间线。
//
// 只收 InvolvedObject.Kind == PodGroup 的事件：Pod 的绑定/启停/驱逐、Job 的 Created/Completed、
// VolcanoJob 的流水都不属于「调度事件」，它们要么在作业行里（状态 + 原因），要么是 kubectl describe
// 的事。这里保留 PodGroup 原文是为了能拿去和 kubectl 对照（中文进正文、原文进 meta）。
// gangNotApplicable：这些结论下，「整组放不下」不是当前要解释的事。
//
// 被抢占 / 准入超时退回 / 待准入 / 配额不足 / 队列冻结——问题都发生在 Kueue 那一层，
// 结论各自有专门的事件和任务行原因，再补一句「gang 无法满足」只会把两件事混成一件。
func gangNotApplicable(code string) bool {
	switch code {
	case ReasonPreempted, ReasonReadyTimeout, ReasonSuspend, ReasonQuota, ReasonFrozen, ReasonOrphan:
		return true
	}
	return false
}

// staleGangEvent 判断一条 PodGroup 原生「gang 未就绪」事件是不是上一轮遗留。
//
// 原生事件是按 UID 去重入库的，历史事件会一直留在时间线上；但作业此刻若已经不在落地阶段
// （没准入 / 被抢 / 被退回），这句话描述的是过去，中文结论必须标明来源，不能说成现状。
func staleGangEvent(s *snapshot, reasons map[string]reasonResult, pgName string) (bool, string) {
	if s == nil {
		return false, ""
	}
	for _, j := range s.Jobs {
		if j.PodGroup != pgName {
			continue
		}
		r, ok := reasons[j.Namespace+"/"+j.Name]
		if ok && gangNotApplicable(r.Code) {
			return true, "上一轮遗留（作业当前未在落地：" + r.Label + "）"
		}
		if !j.Admitted || len(j.Pods) == 0 {
			return true, "上一轮遗留（作业当前不在落地阶段）"
		}
		return false, ""
	}
	return false, ""
}

func (a *App) ingestKubeEvents(ctx context.Context) {
	list, err := a.cluster.cs.CoreV1().Events("").List(ctx, metav1ListAll)
	if err != nil {
		return
	}
	// 原生事件是按 UID 去重入库的，历史条目会一直留在时间线上。
	// 判「这条是不是在讲过去」必须看作业此刻的状态，所以先取一份快照与结论。
	s, _, _ := a.current()
	var reasons map[string]reasonResult
	if s != nil {
		reasons = reasonsOf(s)
	}

	for _, ev := range list.Items {
		kind := ev.InvolvedObject.Kind
		comp := ev.Source.Component
		if kind != "PodGroup" {
			continue
		}
		lv := "info"
		switch {
		case strings.Contains(ev.Reason, "Unschedulable"):
			lv = "warn"
		case strings.Contains(ev.Reason, "Preempt"), strings.Contains(ev.Reason, "Evict"), strings.Contains(ev.Reason, "Failed"):
			lv = "err"
		case strings.Contains(ev.Reason, "Scheduled"), strings.Contains(ev.Reason, "Ready"):
			lv = "ok"
		}
		// gang 未就绪的原生事件：作业此刻若已经不在落地阶段（被抢占 / 被超时退回 / 还在等配额），
		// 这句话描述的是上一轮，正文必须标出来，否则会和抢占事件排在一起、互相矛盾。
		staleNote := ""
		if strings.Contains(ev.Reason, "Unschedulable") {
			if stale, note := staleGangEvent(s, reasons, ev.InvolvedObject.Name); stale {
				staleNote = note
			}
		}
		meta := fmt.Sprintf("%s/%s · reason=%s · source=%s · 原文：%s", kind, ev.InvolvedObject.Name, ev.Reason, comp, oneLine(ev.Message))
		if staleNote != "" {
			meta = staleNote + " · " + meta
		}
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
		if staleNote != "" {
			msg = "（上一轮遗留）" + msg
			lv = "info" // 陈述历史，不再是当下的告警
		}
		a.events.add(Event{
			ID:      "k8s-" + string(ev.UID),
			Time:    eventTime(ev),
			Level:   lv,
			Kind:    "podgroup",
			Subject: ev.InvolvedObject.Name,
			Message: msg,
			Meta:    meta,
			Source:  "k8s-event",
		})
	}
}

// zhKubeEvent 把 PodGroup 原生事件的英文原文翻成中文结论。
//
// 为什么只翻 PodGroup：调度事件只围绕 PodGroup 上报（Pod/Job 的状态变化不进时间线），
// 所以这里只需要处理「整组现在怎么样」这一种语义。原文不丢——它是唯一能拿去 kubectl 对照的东西，
// 中文进正文、原文进 meta。
func zhKubeEvent(kind, reason, message string) (string, bool) {
	if kind != "PodGroup" {
		return "", false
	}
	// PodGroup 的事件是"这一组 Pod 能不能一起放"，主语必须是 PodGroup/作业，不能是单 Pod。
	// 原文形如 "PodGroup 未就绪, 8 minAvailable" / "8/8 tasks in gang unschedulable: ..."，
	// 交给 zhScheduleWhy 做词表替换后拼成一句人话；作业名由调用方（Event.Subject）带上。
	return "gang 状态：" + zhScheduleWhy(message), true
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

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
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
