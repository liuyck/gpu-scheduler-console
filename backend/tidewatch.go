package main

// 潮汐窗口的「到点清场」由控制台自己执行，不走 Volcano 的 shuffle action。
//
// 起因（2026-12-17 实测）：TDM 插件的 victimsFn 只负责报候选，真正删 Pod 的
// 只有 shuffle action（v1.12.0 里 ssn.VictimTasks() 的唯一调用者）；而 shuffle
// 在 `Session.Evict → NodeInfo.RemoveTask → Resource.Sub` 上会撞到
// `panic: resource is not sufficient to do operation`——每轮驱逐都让调度器
// CrashLoop 一次（30 秒调度停摆）。所以这里改用控制台自己的 ticker：
//
//	每 tideScanInterval 扫一次
//	  → TDM 未启用或当前在窗口内：什么都不做
//	  → 窗口外：找出 revocable 节点上带 volcano.sh/preemptable 的 Pod
//	  → 每轮最多删 tideMaxPerRound 个，每个作业最多删 1 个（TDM 也是这个粒度）
//
// 删掉之后由各作业自己的控制器重建 Pod，新 Pod 因为窗口外进不了节点，
// 于是回 Pending 等下一个窗口——这正是演示要的"整组让位"。

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	tideScanInterval = 10 * time.Second
	tideMaxPerRound  = 2
	tidePerJobLimit  = 1
	// 只有自己打的潮汐标记才动：没人标记的 Pod（含系统组件）一律不碰。
	tidePreemptableAnno = "volcano.sh/preemptable"
)

// tideVictim 是候选 Pod 的瘦身快照，方便做纯函数挑选与单测。
type tideVictim struct {
	Namespace string
	Name      string
	Job       string
	Node      string
}

// pickTideVictims 从候选里挑这一轮要删的 Pod：
// 先按 Job 分组、每个 Job 只删 1 个，避免一个作业被整组打散后反复重建；
// 组内与组间都按名字排序，保证同一份输入每次挑到同样的对象（可复现、可测试）。
func pickTideVictims(pods []tideVictim, limit int) []tideVictim {
	byJob := map[string][]tideVictim{}
	order := []string{}
	for _, p := range pods {
		job := p.Job
		if job == "" {
			job = p.Namespace + "/" + p.Name
		}
		if _, ok := byJob[job]; !ok {
			order = append(order, job)
		}
		byJob[job] = append(byJob[job], p)
	}
	sort.Strings(order)
	for _, job := range order {
		sort.Slice(byJob[job], func(i, j int) bool { return byJob[job][i].Name < byJob[job][j].Name })
	}
	out := []tideVictim{}
	for round := 0; round < tidePerJobLimit && len(out) < limit; round++ {
		for _, job := range order {
			if round >= len(byJob[job]) {
				continue
			}
			out = append(out, byJob[job][round])
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

// tideJobName 取 Pod 所属作业名：优先 Volcano 的 job-name 标签，其次 batch Job 的
// controller-uid 反查太绕，直接用 ownerReferences（batch Job 会带上）。
func tideJobName(p corev1.Pod) string {
	if v := p.Labels["volcano.sh/job-name"]; v != "" {
		return v
	}
	for _, o := range p.OwnerReferences {
		if o.Kind == "Job" {
			return o.Name
		}
	}
	return ""
}

// runTideWatch 是长期跑的 goroutine；main 里和快照循环一起启动。
func (a *App) runTideWatch(ctx context.Context) {
	t := time.NewTicker(tideScanInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.tideTick(ctx)
		}
	}
}

// tideTick 跑一轮：判断窗口 → 找候选 → 删 Pod → 记账。
func (a *App) tideTick(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	st, err := a.tdmCurrentState(ctx, tdmDefaultSelector)
	if err != nil || st == nil || !st.Enabled || st.InWindow {
		return
	}

	nodes, err := a.cluster.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return
	}
	revocable := map[string]bool{}
	for _, n := range nodes.Items {
		if n.Labels[tdmNodeLabel] != "" {
			revocable[n.Name] = true
		}
	}
	if len(revocable) == 0 {
		return
	}

	pods, err := a.cluster.cs.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return
	}
	cands := []tideVictim{}
	for _, p := range pods.Items {
		if !revocable[p.Spec.NodeName] || p.DeletionTimestamp != nil {
			continue
		}
		if p.Annotations[tidePreemptableAnno] != "true" {
			continue
		}
		if p.Status.Phase != corev1.PodRunning && p.Status.Phase != corev1.PodPending {
			continue
		}
		cands = append(cands, tideVictim{Namespace: p.Namespace, Name: p.Name, Job: tideJobName(p), Node: p.Spec.NodeName})
	}
	if len(cands) == 0 {
		return
	}

	grace := int64(0)
	evicted := []string{}
	for _, v := range pickTideVictims(cands, tideMaxPerRound) {
		err := a.cluster.cs.CoreV1().Pods(v.Namespace).Delete(ctx, v.Name, metav1.DeleteOptions{GracePeriodSeconds: &grace})
		if err != nil {
			a.audit.add(AuditEntry{
				Action: "tdm-evict", Target: v.Namespace + "/" + v.Name, Result: "error",
				Detail: fmt.Sprintf("潮汐窗口外驱逐失败：节点 %s，作业 %s", v.Node, v.Job),
				Note:   err.Error(),
			})
			continue
		}
		evicted = append(evicted, v.Namespace+"/"+v.Name)
	}
	if len(evicted) == 0 {
		return
	}
	a.audit.add(AuditEntry{
		Action: "tdm-evict", Target: "volcano/tdm/" + st.Zone, Result: "ok",
		Detail: fmt.Sprintf("潮汐窗口 %s 已关闭，驱逐 %d 个 preemptable Pod：%s",
			st.RawWindow, len(evicted), strings.Join(evicted, ", ")),
		Note: "由控制台直接删 Pod（不走 Volcano shuffle），新 Pod 因窗口外进不了 revocable 节点，回到 Pending",
	})
}