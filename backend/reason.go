package main

import (
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// 排队/终态原因。原型要求「不能只给一句资源不足」，因此这里是一个可解释的分类器：
// 每个结论都带判定依据（evidence），依据全部来自 apiserver 里的真实对象。
const (
	ReasonQuota     = "quota"
	ReasonAffinity  = "affinity"
	ReasonGang      = "gang"
	ReasonFrozen    = "frozen"
	ReasonWaiting   = "waiting"
	ReasonRunning   = "running"
	ReasonSuspend   = "suspend"   // Kueue 侧未准入 / 作业 suspend，Pod 还没被创建
	ReasonPreempted = "preempted" // 曾经在跑，被抢占/回收后回到 suspend 重新排队（不是一开始就没配额）
	// ReasonReadyTimeout 是 Kueue waitForPodsReady 的驱逐：准入过了但 Pod 在 timeout 内没跑起来，
	// Kueue 撤准入、Job 重新 suspend、配额退回。和「被抢占」不同——没人抢，是落不下去。
	ReasonReadyTimeout = "ready-timeout"
	ReasonAdmitted     = "admitted"  // Kueue 已准入、Pod 已创建，卡在 Volcano 落地（gang 凑不齐）
	ReasonOrphan       = "orphan"    // 只有 PodGroup，找不到宿主 Job，字段无法反算
	ReasonFailed       = "failed"    // 终态：作业已失败，不该再按「资源等待」解释
	ReasonSucceeded    = "succeeded" // 终态：作业已完成
)

type reasonResult struct {
	Code     string   `json:"code"`
	Label    string   `json:"label"`
	Detail   string   `json:"detail"`
	Evidence []string `json:"evidence"`
}

var reasonLabels = map[string]string{
	ReasonQuota:        "配额不足",
	ReasonAffinity:     "亲和性不满足",
	ReasonGang:         "Gang 无法满足",
	ReasonFrozen:       "队列冻结",
	ReasonWaiting:      "资源等待",
	ReasonRunning:      "已调度",
	ReasonSuspend:      "Kueue 准入等待",
	ReasonPreempted:    "被抢占后重新排队",
	ReasonReadyTimeout: "准入超时退回",
	ReasonAdmitted:     "已准入待落地",
	ReasonOrphan:       "无宿主 PodGroup",
	ReasonFailed:       "已失败",
	ReasonSucceeded:    "已完成",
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
	// 判据用 spec.suspend 而不是「Pod 数为 0」：准入刚放行、Pod 还没被 Job 控制器创建的几百毫秒里，
	// suspend 已经为 false，两种状态得分开说，否则页面会谎称「还在等准入」。
	if job.Kind == "Job" && len(job.Pods) == 0 && (job.Suspended || job.Phase == "Pending") {
		res.Code = ReasonSuspend
		if job.Admitted {
			res.Detail = fmt.Sprintf("作业 %s 已通过 Kueue 准入，Pod 正在创建", job.Name)
		} else {
			res.Detail = fmt.Sprintf("作业 %s 处于 suspend，Pod 尚未创建：等 Kueue 把 Workload 准入（QuotaReserved）后才会放开", job.Name)
		}
		// 冻结队列里提交的作业也走到这里（Job 能建、Pod 一个都不会有），
		// 但绝不能归成「准入等待」：一个是等配额自动下来，一个是等人工解冻，处置方向相反。
		// 判据优先用 Kueue 写在 Workload 上的原话 QuotaReserved.reason=Suspended
		// （实测 message: "ClusterQueue cq-x is inactive"），它比「队列行看着像 Closed」更权威；
		// 队列状态只在读不到 Workload 时兜底。
		if frozen, frozenMsg := admissionFrozen(job, s, q, ok); frozen {
			res.Code = ReasonFrozen
			res.Detail = fmt.Sprintf("队列 %s 已冻结：作业 %s 已创建并停在准入前，解冻后自动按 FIFO 准入（冻结期间不会创建 Pod）", job.Queue, job.Name)
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("Kueue 冻结判据：ClusterQueue %s 处于 Hold（页面队列状态=%s）", cqName(job.Queue), q.State))
			if frozenMsg != "" {
				res.Evidence = append(res.Evidence, "Workload condition QuotaReserved/Suspended："+frozenMsg)
			}
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("batch Job %s/%s：suspend=%v，已有 Pod 0 个", job.Namespace, job.Name, job.Suspended),
				"冻结只暂停发配额、不阻止提交：Job 对象已成功创建，Pod 数为 0 是正常现象，不是提交失败",
			)
			return res
		}
		// 准入后没跑起来、被 Kueue 的 waitForPodsReady 退回：这不是「等配额」，
		// 配额给过又被还回去了。混成一句「等准入」会让用户以为队列从没批过。
		// 取「最近一次」两种驱逐里更晚的那个，避免旧账盖新账。
		if !job.PodsReadyTimeoutAt.IsZero() && job.PodsReadyTimeoutAt.After(job.LastPreemptAt) {
			res.Code = ReasonReadyTimeout
			res.Detail = fmt.Sprintf("作业 %s 于 %s 准入后 Pod 没能就绪（整组落不下），Kueue 已撤销准入、把配额退回队列：Pod 已删除、作业回到 suspend，按退避重新排队",
				job.Name, job.PodsReadyTimeoutAt.Local().Format("01-02 15:04"))
			res.Evidence = append(res.Evidence,
				"Workload condition Evicted/True（reason=PodsReadyTimeout），Kueue waitForPodsReady timeout 到期",
				"退回原因不是配额不够，而是准入后落不下：节点碎片（凑不齐整组卡位）或 gang 组不齐",
				fmt.Sprintf("本次落地情况：running=%d / pending=%d / minMember=%d", job.Running, job.Pending, job.MinMember),
			)
			return res
		}

		// 被抢占 / 被 cohort 回收：作业**曾经在跑**，Pod 被删掉后回到 suspend 重新排队。
		// 这一条必须排在「配额不足」之前说：用户在 kubectl describe 里读到的是 Preempted，
		// 页面若只报「配额不足」，等于把因果链第一环丢了——两边看起来在说两件不同的事。
		if !job.LastPreemptAt.IsZero() {
			need := preemptNeed(job)
			by := job.Preemptor
			if by == "" {
				by = "其他队列"
			}
			res.Code = ReasonPreempted
			res.Detail = fmt.Sprintf("作业 %s 于 %s 被队列 %s 抢占（%s），Pod 已全部删除、回到 suspend：现在重新排队等 %d 卡配额",
				job.Name, job.LastPreemptAt.Local().Format("01-02 15:04"), by, preemptKindCN(job.PreemptReason), need)
			if job.AdmissionCode == "WaitingForQuota" && strings.TrimSpace(job.AdmissionNote) != "" {
				res.Detail += "；Kueue 当前结论：" + strings.TrimSpace(job.AdmissionNote)
			}
			res.Evidence = append(res.Evidence,
				"Workload condition Evicted/True："+job.PreemptMsg,
				fmt.Sprintf("preemptor=%s · preemptee=%s（本作业）· 抢占时刻 %s",
					by, job.Queue, job.LastPreemptAt.Local().Format("2006-01-02 15:04:05")),
			)
			// 为什么会「回不去」：队列此刻的账到底卡在哪一层（nominal 还是 borrowingLimit）。
			if ok && q.Capability > 0 {
				res.Evidence = append(res.Evidence, quotaHeadroom(q))
			}
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("running=%d / pending=%d / minMember=%d", job.Running, job.Pending, job.MinMember))
			return res
		}

		// Kueue 已经给了明确结论「配额不够」时就用它的原话，别再笼统说「等准入」：
		// 原文里连「缺几张卡、卡在哪个 flavor」都有，比任何估算都准。
		if job.AdmissionCode == "WaitingForQuota" {
			res.Code = ReasonQuota
			detail := strings.TrimSpace(job.AdmissionNote)
			if detail == "" {
				detail = "配额不足"
			}
			res.Detail = fmt.Sprintf("等 Kueue 发配额（队列 %s）：%s", job.Queue, detail)
			if ok && q.Capability > 0 {
				// 说清卡在哪一层：nominal 用满 ≠ borrowingLimit 打满，处置方向相反。
				if q.BorrowingLimit > 0 && q.Allocated >= q.Capability+q.BorrowingLimit {
					res.Detail += fmt.Sprintf("（队列 %s 的借入额度已打满：nominal %d + borrowingLimit %d = %d 张）",
						q.Name, q.Capability, q.BorrowingLimit, q.Capability+q.BorrowingLimit)
				}
				res.Evidence = append(res.Evidence, quotaHeadroom(q))
			}
			res.Evidence = append(res.Evidence,
				"作业保持 suspend、Pod 不创建：排队发生在准入层，不占用节点",
				"配额释放或 cohort 内被回收后会自动准入，无需重新提交",
			)
			return res
		}
		if ok && q.Capability > 0 {
			res.Evidence = append(res.Evidence, fmt.Sprintf("队列 %s 的准入配额 %d 张（Kueue %s.nominalQuota），已预留 %d 张",
				q.Name, q.Capability, cqName(q.Name), q.QuotaReserved))
		}
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("batch Job %s/%s：suspend=%v phase=%s，已有 Pod 0 个", job.Namespace, job.Name, job.Suspended, job.Phase),
			"Kueue 的准入单位是 Workload；准入前 Job 保持 suspend，Volcano 侧没有可调度的 Pod",
		)
		// 第三轮 D6：Kueue 拒绝的真实原因（例：ExceedsMaxQuota 16 > 8）就在 Workload 的 condition 里，
		// 之前只展示「Kueue 准入等待」，把最关键的数字丢了。这里把原文带上。
		if w := workloadOf(s, job); w != nil {
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("Workload %s/%s：clusterQueue=%s localQueue=%s 需要 %d 卡，admitted=%v quotaReserved=%v",
					w.Namespace, w.Name, w.ClusterQ, w.Queue, w.GPU, w.Admitted, w.QuotaRes))
			for _, c := range w.Conditions {
				if c.Message != "" {
					res.Evidence = append(res.Evidence,
						fmt.Sprintf("Workload condition %s/%s：%s", c.Type, c.Reason, c.Message))
				}
			}
			if len(w.Conditions) > 0 {
				res.Detail = fmt.Sprintf("作业 %s 处于 suspend：Kueue 未准入（%s）", job.Name, firstQuotaMessage(w))
			}
		}
		if u := s.queueByName("root"); u != nil {
			res.Evidence = append(res.Evidence, fmt.Sprintf("集群已分配 %d 卡（Queue/root.allocated），可用额度见 /api/workloads", u.Allocated))
		}
		return res
	}

	// 0.2 终态优先于一切排队归因。
	// 第三轮测试抓到的 D4：Failed 的作业一路掉到最后的「资源等待」，detail 为空、证据是「节点空闲 8/8」——
	// 明明已经结束了，界面还在解释它为什么排不上队。终态必须在这里截断。
	switch job.Phase {
	case "Failed", "Aborted":
		res.Code = ReasonFailed
		res.Detail = fmt.Sprintf("作业已失败（phase=%s）：%d 个 Pod 处于 Failed，不再参与排队", job.Phase, failedPods(job))
		if c := jobCondition(job, "Failed", "Aborted", "BackoffLimitExceeded"); c != nil {
			res.Detail = fmt.Sprintf("作业已失败（phase=%s，reason=%s）：%s", job.Phase, c.Reason, c.Message)
		}
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("宿主 %s/%s phase=%s，Pod 统计：running=%d pending=%d succeeded=%d replicas=%d",
				job.Kind, job.Name, job.Phase, job.Running, job.Pending, job.Succeeded, job.Replicas),
			"终态作业不占用队列额度也不参与 gang，排查方向是 Pod 退出码与 Job 的 backoffLimit/restartPolicy",
		)
		if pg := jobCondition(job, "Unschedulable"); pg != nil {
			res.Evidence = append(res.Evidence, "PodGroup 最后一条调度条件："+pg.Message)
		}
		return res
	case "Completed", "Succeeded":
		res.Code = ReasonSucceeded
		res.Detail = fmt.Sprintf("作业已完成（phase=%s）：%d 个 Pod 成功退出", job.Phase, job.Succeeded)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("宿主 %s/%s phase=%s，succeeded=%d / replicas=%d", job.Kind, job.Name, job.Phase, job.Succeeded, job.Replicas))
		return res
	}

	// 1. 已经在跑的任务不参与排队归因。
	// 这一条必须在「队列冻结」之前：冻结只拦新任务入队，如果放后面，
	// dept-d 一冻结，正在跑的 feature-store 也会被标成「队列冻结」，
	// 恰好把 I/G 段要演示的「已运行任务不受影响」讲反了。
	if job.Phase == "Running" || job.Running >= job.MinMember && job.MinMember > 0 {
		res.Code = ReasonRunning
		res.Detail = "gang 已满足，Pod 已绑定到节点"
		// minMember 是「至少要同时起来几个」，不是「一共几个」。minMember 满足但副本没跑满时（例如
		// VolcanoJob 的 minAvailable 只写了 1、parallelism 写了 2），剩下的 Pod 会按普通调度规则抢剩余资源，
		// 可能长期 Pending —— 这种情况不能简单报「已调度」，否则用户看到 1/2 会以为界面在撒谎。
		if job.Pending > 0 {
			res.Detail = fmt.Sprintf("gang 已满足（minMember=%d），但仍有 %d 个 Pod 未放置：超出 minMember 的副本按普通调度规则争抢剩余资源", job.MinMember, job.Pending)
		}
		res.Evidence = append(res.Evidence, fmt.Sprintf("running=%d / pending=%d / minMember=%d", job.Running, job.Pending, job.MinMember))
		if len(job.NodeNames) > 0 {
			res.Evidence = append(res.Evidence, "绑定节点: "+strings.Join(job.NodeNames, ", "))
		}
		return res
	}

	// 1. 队列冻结优先级最高：Kueue 不会给 Hold 状态的 ClusterQueue 发配额，再怎么等也进不来。
	// 这里判的是「已经有 Pod 在等落地」的情形；冻结队列里新提交的作业在 0.1 就已经归到「队列冻结」。
	if ok && queueFrozen(q.State) {
		res.Code = ReasonFrozen
		res.Detail = fmt.Sprintf("队列 %s 已冻结（ClusterQueue %s 处于 Hold）：新作业可以提交，但拿不到配额，Pod 不会创建；解冻后自动准入", q.Name, cqName(q.Name))
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("ClusterQueue/%s.spec.stopPolicy=Hold", cqName(q.Name)),
			"冻结只拦准入、不拦提交：作业提交后停在准入前，这不是提交失败",
			"正在运行的作业不受冻结影响；解冻后按 BestEffortFIFO 顺序放行",
		)
		return res
	}

	// 1.5 Kueue 明确写着「配额不够」（QuotaReserved.reason=WaitingForQuota）时，
	// 用它带的那句原文替代任何估算：原文里连「缺几张卡、卡在哪个 flavor」都有。
	if job.AdmissionCode == "WaitingForQuota" {
		res.Code = ReasonQuota
		detail := strings.TrimSpace(job.AdmissionNote)
		if detail == "" {
			detail = "配额不足"
		}
		res.Detail = fmt.Sprintf("等 Kueue 发配额（队列 %s）：%s", job.Queue, detail)
		if ok && q.Capability > 0 {
			res.Evidence = append(res.Evidence, fmt.Sprintf("队列 %s：配额 %d 张，已准入 %d 张", q.Name, q.Capability, q.QuotaReserved))
		}
		res.Evidence = append(res.Evidence,
			"作业保持 suspend、Pod 不创建：排队发生在准入层，不占用节点",
			"配额释放或 cohort 内被回收后会自动准入，无需重新提交",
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
		// 口径更正（第三轮 D5）：capacity 是「全集群还能放下多少个这样的 Pod」，
		// 不是单节点上限。原先把两个数混在一句话里，出现「单节点最多 3 个 / 单节点最大空闲 2 卡」的自相矛盾。
		res.Detail = fmt.Sprintf("整组需要 %d 张卡（minMember=%d × %d 卡/Pod），集群当前空闲 %d 张，缺 %d 张；按节点分布全集群最多还能放 %d 个这样的 Pod",
			need, minMember, gpuPerPod, free, need-free, capacity)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("集群空闲卡: %d，单节点最大空闲卡: %d（每节点能放 %d 个 Pod）", free, maxOnOneNode, podsPerNode),
			fmt.Sprintf("gang 要求 %d 个 Pod 同时可放置，当前可放置上限 %d", minMember, capacity),
			freeNodesBrief(s),
		)
		return res
	}

	// 3.5 已经通过 Kueue 准入、Pod 也建出来了，只是 Volcano 没凑齐 gang。
	// 这时候配额早就批下来了，再报「配额不足」是把准入和落地两件事混成一件：
	// 现场（第四次实测）出现过 Workload Admitted、8 个 Pod 全 Pending，页面却说「capability=4 放不下 8 张」。
	if job.Admitted && job.Running < job.MinMember {
		res.Code = ReasonAdmitted
		res.Detail = fmt.Sprintf("已通过 Kueue 准入（配额已预留），Pod 已创建 %d 个但还没凑齐 gang（minMember=%d）：卡在 Volcano 落地，等节点腾出满足约束的整组卡",
			job.Running+job.Pending, job.MinMember)
		res.Evidence = append(res.Evidence,
			fmt.Sprintf("Workload 已 Admitted，batch Job suspend=%v", job.Suspended),
			fmt.Sprintf("running=%d / pending=%d / minMember=%d", job.Running, job.Pending, job.MinMember))
		return res
	}

	// 4. 队列配额（capability）。
	// 注意按「整组需求」比，不是按单 Pod：一个 6 Pod × 1 卡的作业塞进 capability=4 的队列，
	// 第一个 Pod 放得进去，整组永远放不进去 —— 这正是配额不足的典型形态。
	// 口径更正（第三轮 D1）：capability 在 v1.12 的 proportion 里**不构成准入拦截**，
	// 实测 dept-a 8/8 时提交 2 卡作业仍被调度。所以只能说「按份额放不下」，
	// 不能说「Volcano 会拦」，更不能断言「used 大于 capability 不可能出现」。
	if ok && q.Capability > 0 {
		need := minMember * gpuPerPod
		nextAlloc := q.Allocated + need
		if q.Allocated >= q.Capability || nextAlloc > q.Capability {
			res.Code = ReasonQuota
			over := ""
			if q.Allocated > q.Capability {
				over = fmt.Sprintf("（已超出上限 %d 张：Volcano 不拦超配，控制台会把它标出来）", q.Allocated-q.Capability)
			}
			res.Detail = fmt.Sprintf("队列 %s 的 capability=%d 张，已分配 %d 张%s，这个作业整组需要 %d 张（%d Pod × %d 卡），按份额放不下",
				q.Name, q.Capability, q.Allocated, over, need, minMember, gpuPerPod)
			res.Evidence = append(res.Evidence,
				fmt.Sprintf("Queue/%s capability=%d allocated=%d deserved=%d", q.Name, q.Capability, q.Allocated, q.Deserved),
				"Volcano 的 capability 只决定份额与回收资格，不是准入闸门；控制台提交接口按它做前置校验，集群侧强拦要靠 Kueue 的 nominalQuota",
				"所以「超配额作业能跑起来」在真实集群是可能发生的，控制台只能如实展示，不能假装不可能",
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

// admissionFrozen 判断「这个作业是不是因为队列被冻结而没拿到准入」，返回 true 和 Kueue 写下的那句话。
//
// 判据顺序（先权威、后兜底）：
//  1. Workload 的 QuotaReserved 条件 reason=Suspended —— 这是 Kueue 自己的结论，
//     实测 message 为 "ClusterQueue cq-dept-b is inactive"；配额不足时它写的是 WaitingForQuota，
//     两者不会混淆，所以用它当第一判据。
//  2. 读不到 Workload（刚提交还没被控制器接管）时，退回队列行状态：stopPolicy=Hold 会被 loadQueues 映射成 Closed。
func admissionFrozen(job jobInfo, s *snapshot, q queueInfo, hasQueue bool) (bool, string) {
	if job.AdmissionCode == "Suspended" {
		msg := ""
		if w := workloadOf(s, job); w != nil {
			msg = strings.TrimSpace(w.QuotaMessage)
		} else if strings.TrimSpace(job.AdmissionNote) != "" {
			msg = strings.TrimSpace(job.AdmissionNote)
		}
		return true, msg
	}
	if job.AdmissionCode == "" && hasQueue && queueFrozen(q.State) {
		return true, ""
	}
	return false, ""
}

func (j jobInfo) GPUPodNeed() int64 {
	if j.GPUPerPod > 0 {
		return j.GPUPerPod
	}
	return 1
}

// failedPods 用「总数 - 其它已有状态」估算失败 Pod 数：
// Job 的 status 只给 active/succeeded/failed 三类计数，而我们的快照按 Pod 归并，
// 只有 running/pending/succeeded 三个计数，差值是失败或已删除的 Pod。
func failedPods(job jobInfo) int64 {
	n := job.Replicas - job.Running - job.Pending - job.Succeeded
	if n < 0 {
		n = 0
	}
	return n
}

// jobCondition 按 Type 或 Reason 找一个条件，用于把集群里的原文带进结论。
func jobCondition(job jobInfo, keys ...string) *conditionInfo {
	for i := range job.Conditions {
		c := job.Conditions[i]
		for _, k := range keys {
			if strings.EqualFold(c.Type, k) || strings.EqualFold(c.Reason, k) {
				return &job.Conditions[i]
			}
		}
	}
	return nil
}

func findQueue(s *snapshot, name string) (queueInfo, bool) {
	for _, q := range s.Queues {
		if q.Name == name {
			return q, true
		}
	}
	return queueInfo{}, false
}

func (s *snapshot) queueByName(name string) *queueInfo {
	for i := range s.Queues {
		if s.Queues[i].Name == name {
			return &s.Queues[i]
		}
	}
	return nil
}

// workloadOf 找某个任务对应的 Kueue Workload（按 ownerReferences 的宿主作业名匹配）。
func workloadOf(s *snapshot, job jobInfo) *workloadInfo {
	for i := range s.Workloads {
		w := &s.Workloads[i]
		if w.Namespace != job.Namespace {
			continue
		}
		if w.OwnerName == job.Name {
			return w
		}
	}
	return nil
}

// firstQuotaMessage 从 Workload 的 condition 里挑一条最能说明「为什么没准入」的原文。
func firstQuotaMessage(w *workloadInfo) string {
	// 先找 QuotaReserved：这才是「为什么没拿到配额」的原文。
	// 早期直接取「第一条带 message 的 condition」，结果 PodsReady 的
	// "Not all pods are ready or succeeded" 抢在前面，页面就把「还在等配额」写成
	// 「Kueue 未准入（WaitForStart: Not all pods are ready）」——答非所问。
	for _, c := range w.Conditions {
		if c.Type != "QuotaReserved" || c.Message == "" {
			continue
		}
		if c.Reason != "" {
			return c.Reason + ": " + c.Message
		}
		return c.Message
	}
	for _, c := range w.Conditions {
		if c.Message != "" {
			if c.Reason != "" {
				return c.Reason + ": " + c.Message
			}
			return c.Message
		}
	}
	return "Workload 无 condition"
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

// preemptNeed 是一个作业的整组卡数需求（抢占后重排时用来说「现在等几张」）。
func preemptNeed(job jobInfo) int64 {
	gpuPerPod := job.GPUPerPod
	if gpuPerPod <= 0 {
		gpuPerPod = 1
	}
	n := job.MinMember
	if n <= 0 {
		n = job.Replicas
	}
	if n <= 0 {
		n = 1
	}
	return n * gpuPerPod
}

// preemptKindCN 把 Kueue 写在 condition 上的 reason 翻成人话。
// InCohortReclamation = 同 cohort 内出借方的份额被人要回去了；Preempted = 被更高优先级挤掉。
func preemptKindCN(reason string) string {
	switch reason {
	case "InCohortReclamation":
		return "cohort 内回收：出借的份额被原主收回"
	case "Preempted":
		return "被更高优先级的作业抢占"
	}
	if reason == "" {
		return "抢占"
	}
	return reason
}

// quotaHeadroom 说明「这个队列的账卡在哪一层」，这是两种完全不同的处置：
//
//	nominal 用满        → 自己份额吃到上限，要跑更多就得扩 nominalQuota；
//	borrowingLimit 打满 → 连借来的上限也到顶了，即使集群还有空闲卡（那是别人的份额）也进不来。
//	（集群当前**不设** borrowingLimit：借入上限就是整个 cohort 的总量，见 deploy/kueue/10-*.yaml）
//
// 只写一句「配额不足」会把两者混为一谈，用户会去加配额，其实该做的是等别人释放、或调 borrowingLimit。
func quotaHeadroom(q queueInfo) string {
	if q.Capability <= 0 {
		return ""
	}
	total := q.Capability + q.BorrowingLimit
	s := fmt.Sprintf("队列 %s：nominal %d 张", q.Name, q.Capability)
	if q.BorrowingLimit > 0 {
		s += fmt.Sprintf(" + borrowingLimit %d = 占用上限 %d 张", q.BorrowingLimit, total)
	} else {
		s += "（借入不设 per-queue 上限，上限是整个 cohort 的配额总和）"
	}
	s += fmt.Sprintf("，当前已准入 %d 张", q.Allocated)
	if q.QuotaBorrowed > 0 {
		s += fmt.Sprintf("（其中借用 %d 张）", q.QuotaBorrowed)
	}
	switch {
	case q.BorrowingLimit > 0 && q.Allocated >= total:
		s += " —— 借入额度已打满，卡在 borrowingLimit；集群即使有空闲卡也是别的队列的份额，借不进来"
	case q.Allocated >= q.Capability:
		s += " —— 自有 nominal 已用满，超出部分全靠借；这部分份额随时可能被原主 reclaim 回去"
	}
	return s
}
