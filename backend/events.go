package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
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

func (e *eventStore) add(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if ev.ID == "" {
		ev.ID = fmt.Sprintf("%d-%s", time.Now().UnixNano(), ev.Subject)
	}
	if e.seen[ev.ID] {
		return
	}
	e.seen[ev.ID] = true
	e.events = append([]Event{ev}, e.events...)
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
	return e.events[:limit]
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

	for _, j := range s.Jobs {
		for _, c := range j.Conditions {
			if c.Type != "Unschedulable" && !strings.Contains(strings.ToLower(c.Reason), "unschedulable") {
				continue
			}
			key := "pg/" + j.Namespace + "/" + j.Name
			old, ok := a.events.setState(key, c.Reason+"|"+c.Message)
			if ok && old == c.Reason+"|"+c.Message {
				continue
			}
			a.events.add(Event{
				Time: time.Now(), Level: "warn", Kind: "podgroup", Subject: j.Name,
				Message: fmt.Sprintf("<b>%s</b> 无法调度：%s", j.Name, c.Message),
				Meta:    fmt.Sprintf("PodGroup condition reason=%s", c.Reason),
				Source:  "volcano-condition",
			})
		}
	}

	for _, q := range s.Queues {
		key := "queue/" + q.Name
		sig := fmt.Sprintf("%s|%d", q.State, q.Allocated)
		old, ok := a.events.setState(key, sig)
		if !ok || old == sig {
			continue
		}
		lv := "info"
		msg := fmt.Sprintf("队列 <b>%s</b> 分配量 %s", q.Name, sig)
		if strings.HasPrefix(old, "Open") && q.State != "Open" && q.State != "" {
			lv = "warn"
			msg = fmt.Sprintf("队列 <b>%s</b> 已冻结（spec.state=%s），新提交的 PodGroup 只排队", q.Name, q.State)
		}
		a.events.add(Event{Time: time.Now(), Level: lv, Kind: "queue", Subject: q.Name, Message: msg,
			Meta: fmt.Sprintf("capability=%d deserved=%d allocated=%d", q.Capability, q.Deserved, q.Allocated), Source: "console-diff"})
	}

	for _, n := range s.Nodes {
		key := "node/" + n.Name
		sig := fmt.Sprintf("%d/%d", n.UsedGPU, n.GPU)
		old, ok := a.events.setState(key, sig)
		if !ok || old == sig {
			continue
		}
		a.events.add(Event{Time: time.Now(), Level: "info", Kind: "node", Subject: n.Name,
			Message: fmt.Sprintf("节点 <b>%s</b> 卡位占用 %s → %s", n.Name, old, sig),
			Meta:    fmt.Sprintf("zone=%s network.class=%s", n.Zone, n.Network), Source: "console-diff"})
	}

	for _, w := range s.Workloads {
		key := "wl/" + w.Namespace + "/" + w.Name
		sig := fmt.Sprintf("admitted=%v,quota=%v,clusterQueue=%s", w.Admitted, w.QuotaRes, w.ClusterQ)
		old, ok := a.events.setState(key, sig)
		if !ok || old == sig {
			continue
		}
		lv := "info"
		if w.Admitted {
			lv = "ok"
		}
		a.events.add(Event{Time: time.Now(), Level: lv, Kind: "workload", Subject: w.Name,
			Message: fmt.Sprintf("Kueue Workload <b>%s</b> %s", w.Name, sig),
			Meta:    "localQueue=" + w.Queue, Source: "kueue-status"})
	}
}

// ingestKubeEvents 把 volcano / podgroup 相关的原生事件并入时间线。
func (a *App) ingestKubeEvents(ctx context.Context) {
	list, err := a.cluster.cs.CoreV1().Events("").List(ctx, metav1ListAll)
	if err != nil {
		return
	}
	for _, ev := range list.Items {
		kind := ev.InvolvedObject.Kind
		comp := ev.Source.Component
		if kind != "PodGroup" && kind != "Job" && !strings.Contains(comp, "volcano") {
			continue
		}
		lv := "info"
		switch {
		case strings.Contains(ev.Reason, "Unschedulable"):
			lv = "warn"
		case strings.Contains(ev.Reason, "Preempt"), strings.Contains(ev.Reason, "Evict"), strings.Contains(ev.Reason, "Failed"):
			lv = "err"
		case strings.Contains(ev.Reason, "Scheduled"), strings.Contains(ev.Reason, "Created"):
			lv = "ok"
		}
		meta := fmt.Sprintf("%s/%s · reason=%s · source=%s", kind, ev.InvolvedObject.Name, ev.Reason, comp)
		a.events.add(Event{
			ID:      "k8s-" + string(ev.UID),
			Time:    ev.LastTimestamp.Time,
			Level:   lv,
			Kind:    strings.ToLower(kind),
			Subject: ev.InvolvedObject.Name,
			Message: fmt.Sprintf("<b>%s</b> %s", ev.InvolvedObject.Name, ev.Message),
			Meta:    meta,
			Source:  "k8s-event",
		})
	}
}
