package main

// TDM（潮汐调度）的可配置入口。
//
// 场景口径（2026-12-17 用户定的）：只把 tcp 节点做成「白天关、晚上开」，用来表达
// 「白天推理优先、晚上训练优先」：
//
//	20:00-08:00 窗口内 → tcp 节点可调度，但只接受带 volcano.sh/preemptable 的作业（夜间训练铺满）
//	08:00-20:00 窗口外 → tcp 节点对所有作业不可调度，上面的 preemptable Pod 被分批驱逐
//
// 这一层要改两处**集群对象**，所以放在后端做（不是写死脚本）：
//  1. 节点打标 volcano.sh/revocable-zone=<zone>（选中 network.class=tcp 的机器）
//  2. Volcano 调度器配置里 tdm 插件的 tdm.revocable-zone.<zone>: "HH:MM-HH:MM"
//     —— 起始 ≥ 结束时 TDM 自动顺延到次日，所以 20:00-08:00 就是「跨夜」的正确写法
//
// 调度器配置**不热加载**，改完必须滚动重启，否则页面显示改了、实际窗口还是旧的。
// 这是「时间可配置」必须付出的代价，接口返回里会明说。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"
)

const (
	tdmNamespace  = "volcano-system"
	tdmConfMap    = "volcano-scheduler-configmap"
	tdmConfKey    = "volcano-scheduler.conf"
	tdmDeployment = "volcano-scheduler"
	tdmNodeLabel  = "volcano.sh/revocable-zone"
	// 默认只动 tcp 机器：本集群就是 gpu-node-03（az2），rdma 的 01/02 留给白天推理。
	tdmDefaultSelector = "network.class=tcp"
	tdmDefaultZone     = "tcp-night"
	tdmDefaultWindow   = "20:00-08:00"
)

// tdmWindow 是形如 20:00-08:00 的时间窗。分钟数用整数比较，跨夜判断只在一处写。
type tdmWindow struct {
	Start   string `json:"start"`
	End     string `json:"end"`
	StartAt int    `json:"startMinutes"`
	EndAt   int    `json:"endMinutes"`
	Cross   bool   `json:"crossMidnight"`
}

// tdmState 是页面「潮汐调度」面板要的全部信息。
type tdmState struct {
	Enabled    bool      `json:"enabled"`
	Zone       string    `json:"zone"`
	Selector   string    `json:"selector"`
	Window     tdmWindow `json:"window"`
	RawWindow  string    `json:"rawWindow"`
	InWindow   bool      `json:"inWindow"`
	Now        string    `json:"now"`
	NextSwitch string    `json:"nextSwitch"`
	Nodes      []string  `json:"nodes"`
	Note       string    `json:"note"`
}

func parseClock(s string) (int, error) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("时间格式应为 HH:MM，收到 %q", s)
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, fmt.Errorf("时间 %q 不合法（00:00 ~ 23:59）", s)
	}
	return h*60 + m, nil
}

func fmtClock(min int) string {
	min = ((min % 1440) + 1440) % 1440
	return fmt.Sprintf("%02d:%02d", min/60, min%60)
}

// parseWindow 解析 "HH:MM-HH:MM"。跨夜（起始 ≥ 结束）是合法写法而不是错误：
// TDM 就是靠这个把「晚上 8 点到次日早 8 点」表达成一整段。
func parseWindow(raw string) (tdmWindow, error) {
	raw = strings.TrimSpace(strings.Trim(raw, `"`))
	parts := strings.SplitN(raw, "-", 2)
	if len(parts) != 2 {
		return tdmWindow{}, fmt.Errorf("时间窗格式应为 HH:MM-HH:MM，收到 %q", raw)
	}
	s, err := parseClock(parts[0])
	if err != nil {
		return tdmWindow{}, err
	}
	e, err := parseClock(parts[1])
	if err != nil {
		return tdmWindow{}, err
	}
	return tdmWindow{Start: fmtClock(s), End: fmtClock(e), StartAt: s, EndAt: e, Cross: s >= e}, nil
}

func (w tdmWindow) String() string { return w.Start + "-" + w.End }

// covers 判断某一时刻是否落在窗口内。跨夜时是「晚于开始 或 早于结束」。
func (w tdmWindow) covers(now time.Time) bool {
	m := now.Hour()*60 + now.Minute()
	if w.Cross {
		return m >= w.StartAt || m < w.EndAt
	}
	return m >= w.StartAt && m < w.EndAt
}

// nextSwitchAt 算下一次窗口翻转的时刻，页面右上角直接显示「还有多久切换」，
// 演示时不用自己掐表。
func (w tdmWindow) nextSwitchAt(now time.Time) time.Time {
	m := now.Hour()*60 + now.Minute()
	base := now.Truncate(time.Minute)
	next := func(target int) time.Time {
		d := target - m
		if d <= 0 {
			d += 1440
		}
		return base.Add(time.Duration(d) * time.Minute)
	}
	if w.covers(now) {
		return next(w.EndAt)
	}
	return next(w.StartAt)
}

// tdmConfigDoc 把调度器配置读成 map，改完再写回。用 map 而不是字符串替换：
// 手写 YAML 里缩进、引号、注释很容易被改坏，改坏之后是整个调度器起不来。
func (a *App) tdmConfigDoc(ctx context.Context) (map[string]interface{}, string, error) {
	cm, err := a.cluster.cs.CoreV1().ConfigMaps(tdmNamespace).Get(ctx, tdmConfMap, metav1.GetOptions{})
	if err != nil {
		return nil, "", err
	}
	raw := cm.Data[tdmConfKey]
	doc := map[string]interface{}{}
	if strings.TrimSpace(raw) != "" {
		if err := yaml.Unmarshal([]byte(raw), &doc); err != nil {
			return nil, raw, fmt.Errorf("调度器配置解析失败：%v", err)
		}
	}
	return doc, raw, nil
}

// pluginIndex 在 tiers[].plugins[] 里找某个插件，返回 (tier 下标, plugin 下标, 是否存在)。
func pluginIndex(doc map[string]interface{}, name string) (int, int, bool) {
	tiers, _ := doc["tiers"].([]interface{})
	for ti, t := range tiers {
		tm, _ := t.(map[string]interface{})
		plugins, _ := tm["plugins"].([]interface{})
		for pi, p := range plugins {
			pm, _ := p.(map[string]interface{})
			if s, _ := pm["name"].(string); s == name {
				return ti, pi, true
			}
		}
	}
	return -1, -1, false
}

func tdmArgs(doc map[string]interface{}) map[string]interface{} {
	ti, pi, ok := pluginIndex(doc, "tdm")
	if !ok {
		return nil
	}
	tiers, _ := doc["tiers"].([]interface{})
	tm, _ := tiers[ti].(map[string]interface{})
	plugins, _ := tm["plugins"].([]interface{})
	pm, _ := plugins[pi].(map[string]interface{})
	args, _ := pm["arguments"].(map[string]interface{})
	return args
}

// applyTDM 在配置里装上 / 摘掉 tdm 插件，并写入窗口。返回窗口原文。
func applyTDM(doc map[string]interface{}, zone, win string, enable bool) (string, error) {
	key := "tdm.revocable-zone." + zone
	if !enable {
		if ti, pi, ok := pluginIndex(doc, "tdm"); ok {
			tiers, _ := doc["tiers"].([]interface{})
			tm, _ := tiers[ti].(map[string]interface{})
			plugins, _ := tm["plugins"].([]interface{})
			tm["plugins"] = append(plugins[:pi], plugins[pi+1:]...)
		}
		return "", nil
	}
	args := map[string]interface{}{
		key:                win,
		"tdm.evict.period": "20s",
	}
	if ti, pi, ok := pluginIndex(doc, "tdm"); ok {
		tiers, _ := doc["tiers"].([]interface{})
		tm, _ := tiers[ti].(map[string]interface{})
		plugins, _ := tm["plugins"].([]interface{})
		pm, _ := plugins[pi].(map[string]interface{})
		merge := map[string]interface{}{}
		if old, ok := pm["arguments"].(map[string]interface{}); ok {
			for k, v := range old {
				merge[k] = v
			}
		}
		for k, v := range args {
			merge[k] = v
		}
		pm["arguments"] = merge
		return win, nil
	}
	// 没装过：挂到最后一层（和 nodeorder / zoneaware 同一层，插件顺序即打分顺序）。
	tiers, _ := doc["tiers"].([]interface{})
	if len(tiers) == 0 {
		return "", fmt.Errorf("调度器配置里没有 tiers，拒绝改写")
	}
	last, _ := tiers[len(tiers)-1].(map[string]interface{})
	plugins, _ := last["plugins"].([]interface{})
	last["plugins"] = append(plugins, map[string]interface{}{
		"name":      "tdm",
		"arguments": args,
	})
	doc["tiers"] = tiers
	return win, nil
}

// dropShuffle 从 actions 里摘掉 shuffle。越窗驱逐由控制台自己的 tidewatch 执行，
// 不再走 Volcano：shuffle 在 v1.12.0 上每次 Evict 都可能撞
// `panic: resource is not sufficient to do operation`（NodeInfo.RemoveTask 里
// 二次扣账），实测三次驱逐崩两次。留着它只会和控制台抢着删同一批 Pod。
func dropShuffle(doc map[string]interface{}) (changed bool) {
	raw, _ := doc["actions"].(string)
	if strings.TrimSpace(raw) == "" {
		return false
	}
	kept := []string{}
	for _, a := range strings.Split(raw, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if a == "shuffle" {
			changed = true
			continue
		}
		kept = append(kept, a)
	}
	if changed {
		doc["actions"] = strings.Join(kept, ", ")
	}
	return changed
}

// tdmRestart 滚动重启调度器：配置只在启动时读一次，不重启等于白改。
func (a *App) tdmRestart(ctx context.Context) error {
	patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"gpu-console/restartedAt":%q}}}}}`,
		time.Now().Format(time.RFC3339))
	_, err := a.cluster.cs.AppsV1().Deployments(tdmNamespace).
		Patch(ctx, tdmDeployment, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// tdmNodes 返回当前被标记成 revocable 的节点，以及所有符合 selector 的候选节点。
func (a *App) tdmNodes(ctx context.Context, selector string) (labeled []string, candidates []string, err error) {
	all, err := a.cluster.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, err
	}
	sel := parseLabelSelector(selector)
	for _, n := range all.Items {
		if matchSelector(n.Labels, sel) {
			candidates = append(candidates, n.Name)
		}
		if n.Labels[tdmNodeLabel] != "" {
			labeled = append(labeled, n.Name+"("+n.Labels[tdmNodeLabel]+")")
		}
	}
	sort.Strings(labeled)
	sort.Strings(candidates)
	return labeled, candidates, nil
}

// parseLabelSelector 只支持本项目用到的 network.class=tcp 这种单键等式，
// 不做通用实现：通用 selector 解析要引 k8s 的 labels 包，收益不成比例。
func parseLabelSelector(s string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) == 2 && kv[0] != "" {
			out[kv[0]] = kv[1]
		}
	}
	return out
}

func matchSelector(labels, want map[string]string) bool {
	for k, v := range want {
		if labels[k] != v {
			return false
		}
	}
	return len(want) > 0
}

// tdmCurrentState 是 GET 的数据源：全部从集群实时读，不缓存。
func (a *App) tdmCurrentState(ctx context.Context, selector string) (*tdmState, error) {
	doc, raw, err := a.tdmConfigDoc(ctx)
	if err != nil {
		return nil, err
	}
	state := &tdmState{Selector: selector, Now: time.Now().Format("01-02 15:04"), Note: ""}
	args := tdmArgs(doc)
	if args == nil {
		state.Enabled = false
		state.Window, _ = parseWindow(tdmDefaultWindow)
		state.RawWindow = ""
		state.Note = "TDM 未启用：tcp 节点正常参与调度，不做分时"
	} else {
		state.Enabled = true
		for k, v := range args {
			if strings.HasPrefix(k, "tdm.revocable-zone.") {
				state.Zone = strings.TrimPrefix(k, "tdm.revocable-zone.")
				state.RawWindow, _ = v.(string)
				break
			}
		}
		if state.Zone == "" {
			state.Zone = tdmDefaultZone
			state.RawWindow = tdmDefaultWindow
		}
		w, err := parseWindow(state.RawWindow)
		if err != nil {
			state.Note = "窗口无法解析：" + err.Error()
			w, _ = parseWindow(tdmDefaultWindow)
		}
		state.Window = w
		now := time.Now()
		state.InWindow = w.covers(now)
		state.NextSwitch = w.nextSwitchAt(now).Format("01-02 15:04")
		if state.InWindow {
			state.Note = "窗口内：tcp 节点开放给带 preemptable（潮汐）标记的作业"
		} else {
			state.Note = "窗口外：tcp 节点对所有作业关闭，上面的潮汐 Pod 由控制台每 10 秒检查并分批驱逐"
		}
	}
	labeled, candidates, err := a.tdmNodes(ctx, selector)
	if err != nil {
		return state, err
	}
	_ = raw
	state.Nodes = labeled
	if len(candidates) > 0 && len(labeled) == 0 {
		state.Note += fmt.Sprintf("；候选节点 %s 尚未打标", strings.Join(candidates, ","))
	}
	return state, nil
}

// handleTDMGet 给页面「潮汐调度」面板用。
func (a *App) handleTDMGet(w http.ResponseWriter, r *http.Request) {
	selector := r.URL.Query().Get("selector")
	if selector == "" {
		selector = tdmDefaultSelector
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	st, err := a.tdmCurrentState(ctx, selector)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

// handleTDMSet 改窗口 / 启停 TDM。一次调用会动三样东西：节点标签、调度器配置、调度器重启。
func (a *App) handleTDMSet(w http.ResponseWriter, r *http.Request) {
	body := struct {
		Enable   bool   `json:"enable"`
		Zone     string `json:"zone"`
		Start    string `json:"start"`
		End      string `json:"end"`
		Selector string `json:"selector"`
		// Restart=false 时只改配置不算重启（供排障时手动控制）；默认按 true 处理。
		Restart *bool `json:"restart"`
	}{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体必须是 JSON"})
		return
	}
	zone := strings.TrimSpace(body.Zone)
	if zone == "" {
		zone = tdmDefaultZone
	}
	if !queueNameRe.MatchString(zone) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "zone 必须是合法 DNS label（小写字母 / 数字 / -）"})
		return
	}
	selector := strings.TrimSpace(body.Selector)
	if selector == "" {
		selector = tdmDefaultSelector
	}

	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()

	// 1) 启停时先处理节点标签：停用必须摘干净，否则节点永远「只能跑 preemptable」。
	labeled, candidates, err := a.tdmNodes(ctx, selector)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if len(candidates) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("selector %q 没有匹配到任何节点，先确认节点的 network.class 标签", selector),
		})
		return
	}
	for _, n := range candidates {
		var patch []byte
		if body.Enable {
			patch = []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:%q}}}`, tdmNodeLabel, zone))
		} else {
			patch = []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:null}}}`, tdmNodeLabel))
		}
		if _, err := a.cluster.cs.CoreV1().Nodes().Patch(ctx, n, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "节点打标失败: " + err.Error()})
			return
		}
	}

	// 2) 改调度器配置
	doc, raw, err := a.tdmConfigDoc(ctx)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	win := ""
	winNote := ""
	if body.Enable {
		merged := tdmDefaultWindow
		if strings.TrimSpace(body.Start) != "" || strings.TrimSpace(body.End) != "" {
			s := body.Start
			e := body.End
			if s == "" {
				s = "20:00"
			}
			if e == "" {
				e = "08:00"
			}
			w2, err := parseWindow(s + "-" + e)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			merged = w2.String()
		}
		win, err = applyTDM(doc, zone, merged, true)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		w2, _ := parseWindow(win)
		if w2.Cross {
			winNote = fmt.Sprintf("窗口 %s 跨夜：%s 到次日 %s 开放", win, w2.Start, w2.End)
		} else {
			winNote = fmt.Sprintf("窗口 %s：%s-%s 开放，其余时间关闭", win, w2.Start, w2.End)
		}
		if dropShuffle(doc) {
			winNote += "；actions 里原本带 shuffle，已摘掉（越窗驱逐改由控制台执行，避免 Volcano 的双重扣账 panic）"
		}
	} else {
		if _, err := applyTDM(doc, zone, "", false); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		winNote = "已关闭 TDM：tcp 节点对所有作业恢复可调度"
	}

	out, err := yaml.Marshal(doc)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "配置序列化失败: " + err.Error()})
		return
	}
	cm, err := a.cluster.cs.CoreV1().ConfigMaps(tdmNamespace).Get(ctx, tdmConfMap, metav1.GetOptions{})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	cm.Data[tdmConfKey] = string(out)
	if _, err := a.cluster.cs.CoreV1().ConfigMaps(tdmNamespace).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "写配置失败: " + err.Error()})
		return
	}

	// 3) 重启调度器（配置不热加载）
	restart := true
	if body.Restart != nil {
		restart = *body.Restart
	}
	if restart {
		if err := a.tdmRestart(ctx); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "配置已写入但重启调度器失败（新窗口尚未生效）: " + err.Error(),
			})
			return
		}
	}

	a.audit.add(AuditEntry{
		Action: "tdm", Target: "volcano/tdm/" + zone, Result: "ok",
		Detail: fmt.Sprintf("潮汐调度%s：zone=%s，%s，节点 %s", map[bool]string{true: "启用", false: "关闭"}[body.Enable],
			zone, winNote, strings.Join(candidates, ",")),
		Note: "改的是 Volcano 调度器配置 + 节点 revocable 标签；生效需要调度器重启（本次" +
			map[bool]string{true: "已重启", false: "未重启"}[restart] + "）",
	})

	st, err := a.tdmCurrentState(ctx, selector)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "note": winNote, "warning": err.Error()})
		return
	}
	_ = labeled
	_ = raw
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok": true, "note": winNote, "restarted": restart, "state": st,
	})
}
