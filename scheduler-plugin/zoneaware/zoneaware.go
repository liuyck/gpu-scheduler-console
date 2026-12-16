// Package zoneaware 是给 Volcano 写的自定义调度插件（一个真实的 nodeOrderFn）。
//
// 业务背景：算力池里节点分布在多个可用区（topology.zone）和两种网络平面
// （network.class=rdma / tcp）。训练类任务希望同一组 Pod 尽量落在同 zone、
// 且优先 RDMA 网络；推理类任务对网络不敏感，可以接受 tcp。
//
// 任务通过 annotation 表达偏好，插件只负责给节点打分：
//
//	metadata.annotations:
//	  scheduler.zoneaware.volcano.sh/preferred-zone: az1
//	  scheduler.zoneaware.volcano.sh/preferred-network: rdma
//
// 打分规则（满分由权重参数决定，默认 zone=60 / network=40，线上 configmap 用 100/100）：
// 注意：这些分是**直接加到 nodeorder 的分数上**的，Volcano 不做归一化，而 nodeorder 一个插件内部就把
// leastAllocated 与 balancedAllocation 两个 0–100 子分相加（量级 0–200）。所以权重给小了（比如 30）
// 就会被 nodeorder 的 30+ 分差直接盖掉，偏好形同不存在；线上统一用 100 与之对齐。
//   - zone 命中 + 网络命中：100
//   - 只命中 zone：60
//   - 只命中网络：40
//   - 都没命中：0
//   - 节点被标记为不可撤销区（TDM 回收窗口之外）时额外扣 50，避免把长期任务塞进去
//
// 插件需要和 volcano-scheduler 一起编译（Volcano 的插件注册表是编译期注册的），
// 构建脚本见同目录 build.sh。
package zoneaware

import (
	"fmt"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

const (
	// PluginName 必须与 scheduler 配置里的 name 一致
	PluginName = "zoneaware"

	annotationZone    = "scheduler.zoneaware.volcano.sh/preferred-zone"
	annotationNetwork = "scheduler.zoneaware.volcano.sh/preferred-network"

	labelZone    = "topology.zone"
	labelNetwork = "network.class"
	// labelRevocableZone 是 Volcano TDM 使用的节点标签：volcano.sh/revocable-zone=<zone>。
	// 只要它有值，说明这台机器处于「分时借给 K8s」的范围内，长期任务应尽量避开；
	// labelRevocableNode 是运维侧额外打的提示标签，两者任一命中都扣分。
	labelRevocableZone = "volcano.sh/revocable-zone"
	labelRevocableNode = "volcano.sh/revocable-node"
)

type zoneAwarePlugin struct {
	arguments framework.Arguments

	zoneWeight    float64
	networkWeight float64
}

// New 注册插件时被调用
func New(arguments framework.Arguments) framework.Plugin {
	p := &zoneAwarePlugin{arguments: arguments, zoneWeight: 60, networkWeight: 40}
	if v, ok := argFloat(arguments, "zoneaware.zoneWeight"); ok {
		p.zoneWeight = v
	}
	if v, ok := argFloat(arguments, "zoneaware.networkWeight"); ok {
		p.networkWeight = v
	}
	return p
}

// argFloat 兼容 configmap 里的字符串与数值。
// 不能用 framework.Arguments.GetFloat64：它只认 float64/int，而 configmap 里的
// "60" 是字符串，会被判为无法解析并**静默回退默认值**（日志只有一行 warning）。
func argFloat(a framework.Arguments, key string) (float64, bool) {
	raw, ok := a[key]
	if !ok {
		return 0, false
	}
	switch v := raw.(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			return f, true
		}
	}
	klog.Warningf("zoneaware: 参数 %s=%v 无法解析为数值，使用默认值", key, raw)
	return 0, false
}

func (p *zoneAwarePlugin) Name() string { return PluginName }

func (p *zoneAwarePlugin) OnSessionOpen(ssn *framework.Session) {
	klog.V(2).Infof("zoneaware: session open, zoneWeight=%.1f networkWeight=%.1f", p.zoneWeight, p.networkWeight)

	ssn.AddNodeOrderFn(PluginName, func(task *api.TaskInfo, node *api.NodeInfo) (float64, error) {
		return p.score(task, node), nil
	})

	// 把打分结果落到日志里，便于现场演示「插件真的生效」
	ssn.AddEventHandler(&framework.EventHandler{
		AllocateFunc: func(event *framework.Event) {
			if event.Task == nil {
				return
			}
			nodeName := event.Task.NodeName
			klog.Infof("zoneaware: task %s/%s placed on node %s", event.Task.Namespace, event.Task.Name, nodeName)
		},
	})
}

func (p *zoneAwarePlugin) OnSessionClose(ssn *framework.Session) {}

func (p *zoneAwarePlugin) score(task *api.TaskInfo, node *api.NodeInfo) float64 {
	var pod *v1.Pod
	if task != nil {
		pod = task.Pod
	}
	labels := map[string]string{}
	if node != nil && node.Node != nil {
		labels = node.Node.Labels
	}

	wantZone, wantNet := "", ""
	if pod != nil {
		wantZone = pod.Annotations[annotationZone]
		wantNet = pod.Annotations[annotationNetwork]
	}

	var score float64
	if wantZone != "" && labels[labelZone] == wantZone {
		score += p.zoneWeight
	}
	if wantNet != "" && labels[labelNetwork] == wantNet {
		score += p.networkWeight
	}

	// 没有任何偏好时给中性分，避免把无偏好任务全部塞到同一批节点
	if wantZone == "" && wantNet == "" {
		score = 100 / 2
	}

	if labels[labelRevocableZone] != "" || labels[labelRevocableNode] == "true" {
		score -= 50
	}
	if score < 0 {
		score = 0
	}
	return score
}

// 供单元测试/演示使用
func (p *zoneAwarePlugin) String() string {
	return fmt.Sprintf("%s(zone=%.0f,network=%.0f)", PluginName, p.zoneWeight, p.networkWeight)
}
