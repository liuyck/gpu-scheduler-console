package main

import (
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// 四类排队原因。原型要求「不能只给一句资源不足」，因此这里是一个可解释的分类器：
// 每个结论都带判定依据（evidence），依据全部来自 apiserver 里的真实对象。
const (
	ReasonQuota    = "quota"
	ReasonAffinity = "affinity"
	ReasonGang     = "gang"
	ReasonFrozen   = "frozen"
	ReasonWaiting  = "waiting"
	ReasonRunning  = "running"
	ReasonSuspend  = "suspend" // Kueue 侧未准入 / 作业 suspend，Pod 还没被创建
	ReasonOrphan   = "orphan"  // 只有 PodGroup，找不到宿主 Job，字段无法反算
)

type reasonResult struct {
	Code     string   `json:"code"`
	Label    string   `json:"label"`
	Detail   string   `json:"detail"`
	Evidence []string `json:"evidence"`
}

var reasonLabels = map[string]string{
	ReasonQuota:    "配额不足",
	ReasonAffinity: "亲和性不满足",
	ReasonGang:     "Gang 无法满足",
	ReasonFrozen:   "队列冻结",
	ReasonWaiting:  "资源等待",
	ReasonRunning:  "已调度",
	ReasonSuspend:  "Kueue 准入等待",
	ReasonOrphan:   "无宿主 PodGroup",
}

// explain 对单个任务给出排队/调度原因。
//
// 外面这层只做一件事：把 Label 与最终的 Code 对齐。
// 早期版本在函数开头就把 Label 初始化成「资源等待」，之后只改 Code 不改 Label，
// 于是每一个结论（包括「已调度」）在弹窗里都显示成「资源等待（running）」——
// 报告里 P1-1 抓到的正是这个问题。
func explain(job jobInfo, s *snapshot) reasonResult {
	res := explainInner(job, s)
	if lb, ok := reasonLabels[res.Code]; ok {
		res.Label = lb
	}
	return res
}

func explainInner(job jobInfo, s *snapshot) reasonResult {
	res := reasonResult{Code: ReasonWaiting, Label: reasonLabels[ReasonWaiting]}

	q, ok := findQueue(s, job.Queue)

	// 0. 没有宿主 Job 的 PodGroup：它本身不是「一个任务」，字段也无法从 Pod 反算，
	// 与其给一个看着像正常任务的结论，不如直接说明它的处境（这是报告的 P0-1 里最误导人的一种）。
	if job.Orphan {
		res.Code = ReasonOrphan
		res.Detail = "这个 PodGroup 没有宿主 Job（ownerReferences 里找不到 kind=Job），通常是控制器临时组件或已被删除的作业残留"
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("PodGroup %s/%s：phase=%s running=%d minMember=%d", job.Namespace, job.Name, job.Phase, job.Running, job.MinMember),
			"副本数 / 单 Pod 卡数 / 绑定节点只能从 Pod 反算，没有宿主 Job 就没有可归属的 Pod",
		)
		return res
	}

	// 0.1 Kueue 管控的 batch Job 处于 suspend：Pod 根本还没被创建，
	// 这时去归因到 gang / 配额都是在解释一个不存在的调度过程。
	if job.Kind == "Job" && job.Phase == "Pending" && len(job.Pods) == 0 {
		res.Code = ReasonSuspend
		res.Detail = fmt.Sprintf("作业 %s 处于 suspend，Pod 尚未创建：等 Kueue 把 Workload 准入（QuotaReserved）后才会放开", job.Name)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("batch Job %s/%s：phase=%s，已有 Pod 0 个", job.Namespace, job.Name, job.Phase),
			"Kueue 的准入单位是 Workload，不是 Volcano 的 PodGroup；准入前 Volcano 侧没有可调度的 Pod",
			"若一直不放开，先看 ClusterQueue 的配额与 LocalQueue 的映射（/api/workloads 可见 admitted / quotaReserved）",
		)
		return res
	}

	// 1. 已经在跑的任务不参与排队归因。
	// 这一条必须在「队列冻结」之前：冻结只拦新任务入队，如果放后面，
	// dept-d 一冻结，正在跑的 feature-store 也会被标成「队列冻结」，
	// 恰好把 I/G 段要演示的「已运行任务不受影响」讲反了。
	if job.Phase == "Running" || job.Running >= job.MinMember && job.MinMember > 0 {
		res.Code = ReasonRunning
		res.Detail = "gang 已满足，Pod 已绑定到节点"
		res.Evidence = append(res.Evidence, fmt.Sprintf("running=%d / minMember=%d", job.Running, job.MinMember))
		if len(job.NodeNames) > 0 {
			res.Evidence = append(res.Evidence, "绑定节点: "+strings.Join(job.NodeNames, ", "))
		}
		return res
	}

	// 1. 队列冻结优先级最高：只要队列不 Open，新任务什么都不用谈
	if ok && queueFrozen(q.State) {
		res.Code = ReasonFrozen
		res.Detail = fmt.Sprintf("队列 %s 处于 %s 状态，enqueue 直接跳过该队列的所有 PodGroup", q.Name, q.State)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("Queue/%s.spec.state=%s", q.Name, q.State),
			"冻结只影响新任务入队，不影响已运行任务；解冻后按优先级重新入队",
		)
		return res
	}

	// 2. 亲和/节点选择器没有任何候选节点
	if cand, total := candidateNodes(job, s); total > 0 && len(cand) == 0 {
		res.Code = ReasonAffinity
		res.Detail = "任务的 nodeSelector / nodeAffinity 在集群中匹配不到任何可用节点"
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("nodeSelector=%v", job.Selector.MatchLabels),
			fmt.Sprintf("集群节点标签: %s", nodeLabelBrief(s)),
			"注意：predicates 插件过滤后若候选节点为空，PodGroup 会一直停留在 Inqueue",
		)
		return res
	}

	// 3. gang 无法满足：整组一次放不下
	gpuPerPod := job.GPUPerPod
	if gpuPerPod <= 0 {
		gpuPerPod = 1
	}
	minMember := job.MinMember
	if minMember <= 0 {
		minMember = job.Replicas
	}
	if minMember <= 0 {
		minMember = 1
	}
	need := minMember * gpuPerPod
	free := s.freeGPU()
	maxOnOneNode := s.maxFreeOnOneNode()
	podsPerNode := maxOnOneNode / gpuPerPod
	capacity := podsPerNode * int64(len(candidateNodesLoose(job, s)))
	if free < need || capacity < minMember {
		res.Code = ReasonGang
		res.Detail = fmt.Sprintf("整组需要 %d 张卡（minMember=%d × %d 卡/Pod），集群当前只有 %d 张空闲，且单节点最多能容纳 %d 个 Pod",
			need, minMember, gpuPerPod, free, capacity)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("集群空闲卡: %d，单节点最大空闲卡: %d", free, maxOnOneNode),
			fmt.Sprintf("gang 要求 %d 个 Pod 同时可放置，当前可放置上限 %d", minMember, capacity),
			freeNodesBrief(s),
		)
		return res
	}

	// 4. 队列配额（capability 硬上限）。
	// 注意按「整组需求」比，不是按单 Pod：一个 6 Pod × 1 卡的作业塞进 capability=4 的队列，
	// 第一个 Pod 放得进去，整组永远放不进去 —— 这正是配额不足的典型形态。
	if ok && q.Capability > 0 {
		need := minMember * gpuPerPod
		nextAlloc := q.Allocated + need
		if q.Allocated >= q.Capability || nextAlloc > q.Capability {
			res.Code = ReasonQuota
			res.Detail = fmt.Sprintf("队列 %s 的 capability=%d 张，已分配 %d 张，这个作业整组需要 %d 张（%d Pod × %d 卡），放不下",
				q.Name, q.Capability, q.Allocated, need, minMember, gpuPerPod)
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("Queue/%s capability=%d allocated=%d deserved=%d", q.Name, q.Capability, q.Allocated, q.Deserved),
				fmt.Sprintf("借用判定：allocated(%d) %s deserved(%d)，deserved 之内的部分才是本队列的保底份额", q.Allocated, cmp(q.Allocated, q.Deserved), q.Deserved),
				"capability 是硬上限，所以「used 大于 capability」在真实集群里不可能出现（见 docs/02 诊断）",
			)
			return res
		}
		res.Detail = fmt.Sprintf("队列剩余额度 %d 张，作业需要 %d 张；当前等待属于正常调度周期", q.Capability-q.Allocated, need)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("Queue/%s capability=%d allocated=%d", q.Name, q.Capability, q.Allocated))
		return res
	}

	res.Evidence = append(res.Evidence, freeNodesBrief(s))
	return res
}

func (j jobInfo) GPUPodNeed() int64 {
	if j.GPUPerPod > 0 {
		return j.GPUPerPod
	}
	return 1
}

func findQueue(s *snapshot, name string) (queueInfo, bool) {
	for _, q := range s.Queues {
		if q.Name == name {
			return q, true
		}
	}
	return queueInfo{}, false
}

func (s *snapshot) freeGPU() int64 {
	var total int64
	for _, n := range s.Nodes {
		if !n.Ready || n.Unschedulable {
			continue
		}
		total += n.freeGPU()
	}
	return total
}

func (s *snapshot) maxFreeOnOneNode() int64 {
	var max int64
	for _, n := range s.Nodes {
		if !n.Ready || n.Unschedulable {
			continue
		}
		if f := n.freeGPU(); f > max {
			max = f
		}
	}
	return max
}

// candidateNodes 严格按 nodeSelector 过滤；total 为可用节点总数。
func candidateNodes(job jobInfo, s *snapshot) ([]nodeInfo, int) {
	var out []nodeInfo
	total := 0
	for _, n := range s.Nodes {
		if !n.Ready || n.Unschedulable {
			continue
		}
		total++
		if job.Selector != nil {
			match := true
			for k, v := range job.Selector.MatchLabels {
				if n.Labels[k] != v {
					match = false
					break
				}
			}
			if !match {
				continue
			}
		}
		if job.Affinity != nil && job.Affinity.NodeAffinity != nil {
			if !matchNodeAffinity(job.Affinity, n.Labels) {
				continue
			}
		}
		out = append(out, n)
	}
	return out, total
}

func candidateNodesLoose(job jobInfo, s *snapshot) []nodeInfo {
	cand, _ := candidateNodes(job, s)
	return cand
}

func matchNodeAffinity(aff *corev1.Affinity, labels map[string]string) bool {
	if aff == nil || aff.NodeAffinity == nil || aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return true
	}
	for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		matched := true
		for _, req := range term.MatchExpressions {
			val, ok := labels[req.Key]
			switch req.Operator {
			case corev1.NodeSelectorOpIn:
				if !ok || !contains(req.Values, val) {
					matched = false
				}
			case corev1.NodeSelectorOpNotIn:
				if ok && contains(req.Values, val) {
					matched = false
				}
			case corev1.NodeSelectorOpExists:
				if !ok {
					matched = false
				}
			case corev1.NodeSelectorOpDoesNotExist:
				if ok {
					matched = false
				}
			}
			if !matched {
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func nodeLabelBrief(s *snapshot) string {
	var parts []string
	for _, n := range s.Nodes {
		parts = append(parts, fmt.Sprintf("%s(zone=%s,net=%s)", n.Name, n.Zone, n.Network))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

func freeNodesBrief(s *snapshot) string {
	var parts []string
	for _, n := range s.Nodes {
		parts = append(parts, fmt.Sprintf("%s 空闲 %d/%d 卡", n.Name, n.freeGPU(), n.GPU))
	}
	sort.Strings(parts)
	return strings.Join(parts, "；")
}

func cmp(a, b int64) string {
	switch {
	case a > b:
		return ">"
	case a < b:
		return "<"
	default:
		return "="
	}
}
