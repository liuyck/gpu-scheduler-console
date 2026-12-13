package main

import (
	"context"
	"fmt"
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
		// 早期版本把整个 "state|allocated" 签名直接塞进「分配量 %s」，
		// 于是事件流里出现「队列 dept-c 分配量 Bogus|0」这种把状态当数量打印的怪句。
		// 现在把两种变化分开成两句话：状态变化与分配量变化。
		oldState, oldAlloc := splitQueueSig(old)
		var msg string
		lv := "info"
		switch {
		case oldState != q.State && q.State != "":
			msg = fmt.Sprintf("队列 <b>%s</b> 状态 %s → %s", q.Name, orDash(oldState), q.State)
			if q.State != "Open" {
				lv = "warn"
				msg += "（冻结：新提交的作业会被 admission webhook 拒绝，已在跑的 Pod 不受影响）"
			} else {
				lv = "ok"
				msg += "（解冻，恢复接收新作业）"
			}
		default:
			msg = fmt.Sprintf("队列 <b>%s</b> 已分配 %s → %d 张卡", q.Name, orDash(oldAlloc), q.Allocated)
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
			Time:    eventTime(ev),
			Level:   lv,
			Kind:    strings.ToLower(kind),
			Subject: ev.InvolvedObject.Name,
			Message: fmt.Sprintf("<b>%s</b> %s", ev.InvolvedObject.Name, ev.Message),
			Meta:    meta,
			Source:  "k8s-event",
		})
	}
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

func splitQueueSig(sig string) (state, allocated string) {
	if i := strings.LastIndex(sig, "|"); i >= 0 {
		return sig[:i], sig[i+1:]
	}
	return sig, ""
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}
