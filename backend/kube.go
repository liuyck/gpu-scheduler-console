package main

import (
	"context"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// gpuResource 是模拟加速卡的扩展资源名。集群里由 fake-gpu device plugin 上报，
// 因此不需要真实 GPU，调度器看到的却是一等公民资源。
const gpuResource = "nvidia.com/gpu"

var (
	gvrVcJob    = schema.GroupVersionResource{Group: "batch.volcano.sh", Version: "v1alpha1", Resource: "jobs"}
	gvrPodGroup = schema.GroupVersionResource{Group: "scheduling.volcano.sh", Version: "v1beta1", Resource: "podgroups"}
	gvrQueue    = schema.GroupVersionResource{Group: "scheduling.volcano.sh", Version: "v1beta1", Resource: "queues"}
	gvrWorkload = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta1", Resource: "workloads"}
)

type cluster struct {
	cs  kubernetes.Interface
	dyn dynamic.Interface
}

func newCluster(kubeconfig string) (*cluster, error) {
	var (
		cfg *rest.Config
		err error
	)
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &cluster{cs: cs, dyn: dyn}, nil
}

// ---------------------------------------------------------------- 数据模型

type conditionInfo struct {
	Type    string
	Status  string
	Reason  string
	Message string
	Since   time.Time
}

type nodeInfo struct {
	Name          string
	GPU           int64
	UsedGPU       int64
	Zone          string
	Network       string
	Ready         bool
	Unschedulable bool
	Taints        []string
	Labels        map[string]string
	RevocableZone string
	Pods          []string
}

func (n nodeInfo) freeGPU() int64 {
	free := n.GPU - n.UsedGPU
	if free < 0 {
		return 0
	}
	return free
}

type jobInfo struct {
	Name          string
	Namespace     string
	Queue         string
	Phase         string
	Kind          string // VolcanoJob / PodGroup
	Priority      int64
	PriorityCls   string
	MinMember     int64
	GPUPerPod     int64
	Replicas      int64
	GPUTotal      int64
	Running       int64
	Pending       int64
	Succeeded     int64
	CreatedAt     time.Time
	NodeNames     []string
	Pods          []string
	Conditions    []conditionInfo
	Selector      *metav1.LabelSelector
	Taints        []corev1.Taint
	Affinity      *corev1.Affinity
	Annotations   map[string]string
	LastPreemptAt time.Time
}

type queueInfo struct {
	Name        string
	Dept        string
	Capability  int64
	Guarantee   int64
	Allocated   int64
	Deserved    int64
	Reclaimable bool
	State       string
	Weight      int64
	Pending     int64
	Running     int64
	Inqueue     int64
}

type podSnapshot struct {
	Name      string
	Namespace string
	Node      string
	GPU       int64
	Phase     string
	Job       string
	CreatedAt time.Time
}

type workloadInfo struct {
	Name       string
	Namespace  string
	Queue      string
	ClusterQ   string
	Admitted   bool
	QuotaRes   bool
	Conditions []conditionInfo
	CreatedAt  time.Time
	Pods       []string
}

type snapshot struct {
	At            time.Time
	Nodes         []nodeInfo
	Jobs          []jobInfo
	Queues        []queueInfo
	Pods          []podSnapshot
	Workloads     []workloadInfo
	SchedulerVer  string
	SchedulerPods []string
	Problems      []string
}

// ---------------------------------------------------------------- 采集

func (c *cluster) snapshot(ctx context.Context) (*snapshot, error) {
	s := &snapshot{At: time.Now()}

	nodeList, err := c.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	podList, err := c.cs.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}

	podsByNode := map[string][]corev1.Pod{}
	for _, p := range podList.Items {
		if p.Spec.NodeName == "" {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		podsByNode[p.Spec.NodeName] = append(podsByNode[p.Spec.NodeName], p)
	}

	for _, n := range nodeList.Items {
		// TDM 的 revocable 语义读的是节点 label（volcano.sh/revocable-zone），
		// 这里 label 优先、annotation 兜底，避免运维手工标注方式不同导致控制台漏报。
		revocable := n.Labels["volcano.sh/revocable-zone"]
		if revocable == "" {
			revocable = n.Annotations["volcano.sh/revocable-zone"]
		}
		ni := nodeInfo{
			Name:          n.Name,
			Labels:        n.Labels,
			Zone:          n.Labels["topology.zone"],
			Network:       n.Labels["network.class"],
			RevocableZone: revocable,
			Ready:         nodeReady(n),
			Unschedulable: n.Spec.Unschedulable,
		}
		ni.GPU = quantityGPU(n.Status.Allocatable)
		if ni.GPU == 0 {
			ni.GPU = quantityGPU(n.Status.Capacity)
		}
		for _, t := range n.Spec.Taints {
			ni.Taints = append(ni.Taints, t.Key+"="+t.Value+":"+string(t.Effect))
		}
		for _, p := range podsByNode[n.Name] {
			ni.Pods = append(ni.Pods, p.Namespace+"/"+p.Name)
			ni.UsedGPU += podGPU(p)
			s.Pods = append(s.Pods, podSnapshot{
				Name: p.Name, Namespace: p.Namespace, Node: p.Spec.NodeName, GPU: podGPU(p),
				Phase: string(p.Status.Phase), Job: p.Labels["volcano.sh/job-name"], CreatedAt: p.CreationTimestamp.Time,
			})
		}
		s.Nodes = append(s.Nodes, ni)
	}
	sort.Slice(s.Nodes, func(i, j int) bool { return s.Nodes[i].Name < s.Nodes[j].Name })

	// 未绑定的 Pod 也要进快照，用于判断排队任务
	for _, p := range podList.Items {
		if p.Spec.NodeName != "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		s.Pods = append(s.Pods, podSnapshot{
			Name: p.Name, Namespace: p.Namespace, GPU: podGPU(p),
			Phase: string(p.Status.Phase), Job: p.Labels["volcano.sh/job-name"], CreatedAt: p.CreationTimestamp.Time,
		})
	}

	c.loadQueues(ctx, s)
	c.loadJobs(ctx, s)
	c.loadWorkloads(ctx, s)
	c.loadSchedulerInfo(ctx, s)
	return s, nil
}

func (c *cluster) loadQueues(ctx context.Context, s *snapshot) {
	list, err := c.dyn.Resource(gvrQueue).List(ctx, metav1.ListOptions{})
	if err != nil {
		s.Problems = append(s.Problems, "读取 Volcano Queue 失败: "+err.Error())
		return
	}
	for _, item := range list.Items {
		q := queueInfo{Name: item.GetName(), State: "Unknown", Weight: 1}
		q.Capability = nestedInt64(item.Object, "spec", "capability", gpuResource)
		// Queue.spec.guarantee 在 v1.12 的 schema 里是 {resource: {<resource>: 数量}}，
		// 直接写 guarantee: {nvidia.com/gpu: 4} 会被 apiserver 当 unknown field 丢掉，
		// 所以这里先按新结构读，再退回平铺写法兼容老版本。
		q.Guarantee = nestedInt64(item.Object, "spec", "guarantee", "resource", gpuResource)
		if q.Guarantee == 0 {
			q.Guarantee = nestedInt64(item.Object, "spec", "guarantee", gpuResource)
		}
		q.Weight = nestedInt64(item.Object, "spec", "weight")
		if q.Weight == 0 {
			q.Weight = 1
		}
		if v, ok, _ := unstructured.NestedBool(item.Object, "spec", "reclaimable"); ok {
			q.Reclaimable = v
		} else {
			q.Reclaimable = true
		}
		if v, ok, _ := unstructured.NestedString(item.Object, "spec", "state"); ok && v != "" {
			q.State = v
		}
		if v, ok, _ := unstructured.NestedString(item.Object, "status", "state"); ok && v != "" {
			q.State = v
		}
		q.Allocated = nestedInt64(item.Object, "status", "allocated", gpuResource)
		// deserved 是 proportion 插件回写的「应得份额」，位置在 spec 而不是 status
		// （v1.12 QueueStatus 只有 allocated/allocated 相关与 inqueue/pending/running）。
		q.Deserved = nestedInt64(item.Object, "spec", "deserved", gpuResource)
		if q.Deserved == 0 {
			q.Deserved = nestedInt64(item.Object, "status", "deserved", gpuResource)
		}
		q.Pending = nestedInt64(item.Object, "status", "pending")
		q.Running = nestedInt64(item.Object, "status", "running")
		q.Inqueue = nestedInt64(item.Object, "status", "inqueue")
		// 部门名放 annotation（中文不能做 label 值），label 里的是 ASCII slug
		q.Dept = item.GetAnnotations()["console.department"]
		if q.Dept == "" {
			q.Dept = item.GetLabels()["console.department"]
		}
		s.Queues = append(s.Queues, q)
	}
	sort.Slice(s.Queues, func(i, j int) bool { return s.Queues[i].Name < s.Queues[j].Name })
}

func (c *cluster) loadJobs(ctx context.Context, s *snapshot) {
	// Volcano Job
	list, err := c.dyn.Resource(gvrVcJob).List(ctx, metav1.ListOptions{})
	if err == nil {
		for _, item := range list.Items {
			j := jobInfo{
				Name: item.GetName(), Namespace: item.GetNamespace(), Kind: "VolcanoJob",
				CreatedAt: item.GetCreationTimestamp().Time, Annotations: item.GetAnnotations(),
			}
			j.Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queue")
			j.PriorityCls, _, _ = unstructured.NestedString(item.Object, "spec", "priorityClassName")
			j.MinMember = nestedInt64(item.Object, "spec", "minAvailable")
			j.Priority = nestedInt64(item.Object, "spec", "priority")
			if j.Priority == 0 {
				for _, sched := range []string{"status", "state"} {
					_ = sched
				}
			}
			j.Phase, _, _ = unstructured.NestedString(item.Object, "status", "state", "phase")
			j.Running = nestedInt64(item.Object, "status", "running")
			j.Pending = nestedInt64(item.Object, "status", "pending")
			j.Succeeded = nestedInt64(item.Object, "status", "succeeded")
			j.Conditions = parseConditions(item.Object, "status", "conditions")
			j.Replicas, j.GPUPerPod, j.Selector, j.Affinity, j.Taints = parseVcTasks(item.Object)
			j.GPUTotal = j.Replicas * j.GPUPerPod
			s.Jobs = append(s.Jobs, j)
		}
	} else {
		s.Problems = append(s.Problems, "读取 VolcanoJob 失败: "+err.Error())
	}

	// PodGroup：补齐 Deployment/Pod 之类由 webhook 生成的组信息
	pgList, err := c.dyn.Resource(gvrPodGroup).List(ctx, metav1.ListOptions{})
	if err == nil {
		for _, item := range pgList.Items {
			name := item.GetName()
			// 真实 Volcano 里 vcjob 的 PodGroup 名是 "<job>-<uid>"（不是同名），
			// 归属关系写在 ownerReferences 上（kind=Job, name=<job>），
			// 所以先按 owner 找宿主 Job，找不到再退回同名匹配。
			owner := ""
			for _, ref := range item.GetOwnerReferences() {
				if ref.Kind == "Job" {
					owner = ref.Name
					break
				}
			}
			if owner == "" {
				owner = item.GetLabels()["volcano.sh/job-name"]
			}
			merged := false
			for i := range s.Jobs {
				same := s.Jobs[i].Namespace == item.GetNamespace() &&
					(s.Jobs[i].Name == owner || (owner == "" && s.Jobs[i].Name == name))
				if same {
					merged = true
					if s.Jobs[i].MinMember == 0 {
						s.Jobs[i].MinMember = nestedInt64(item.Object, "spec", "minMember")
					}
					if s.Jobs[i].Queue == "" {
						s.Jobs[i].Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queue")
					}
					if s.Jobs[i].Phase == "" {
						s.Jobs[i].Phase, _, _ = unstructured.NestedString(item.Object, "status", "phase")
					}
					s.Jobs[i].Conditions = append(s.Jobs[i].Conditions, parseConditions(item.Object, "status", "conditions")...)
					break
				}
			}
			if merged {
				continue
			}
			j := jobInfo{
				Name: name, Namespace: item.GetNamespace(), Kind: "PodGroup",
				CreatedAt: item.GetCreationTimestamp().Time, Annotations: item.GetAnnotations(),
			}
			j.Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queue")
			j.MinMember = nestedInt64(item.Object, "spec", "minMember")
			j.Priority = nestedInt64(item.Object, "spec", "priority")
			j.Phase, _, _ = unstructured.NestedString(item.Object, "status", "phase")
			j.Running = nestedInt64(item.Object, "status", "running")
			j.Pending = j.MinMember - j.Running
			j.Conditions = parseConditions(item.Object, "status", "conditions")
			s.Jobs = append(s.Jobs, j)
		}
	}

	// 绑定 Pod 与节点的关系
	podsByJob := map[string][]podSnapshot{}
	for _, p := range s.Pods {
		if p.Job == "" {
			continue
		}
		key := p.Namespace + "/" + p.Job
		podsByJob[key] = append(podsByJob[key], p)
	}
	for i := range s.Jobs {
		key := s.Jobs[i].Namespace + "/" + s.Jobs[i].Name
		for _, p := range podsByJob[key] {
			s.Jobs[i].Pods = append(s.Jobs[i].Pods, p.Name)
			if p.Node != "" {
				s.Jobs[i].NodeNames = appendUnique(s.Jobs[i].NodeNames, p.Node)
			}
			if s.Jobs[i].Replicas == 0 {
				s.Jobs[i].Replicas = int64(len(podsByJob[key]))
				s.Jobs[i].GPUPerPod = p.GPU
				s.Jobs[i].GPUTotal = s.Jobs[i].Replicas * s.Jobs[i].GPUPerPod
			}
		}
	}
	sort.Slice(s.Jobs, func(i, j int) bool { return s.Jobs[i].CreatedAt.After(s.Jobs[j].CreatedAt) })
}

func (c *cluster) loadWorkloads(ctx context.Context, s *snapshot) {
	list, err := c.dyn.Resource(gvrWorkload).List(ctx, metav1.ListOptions{})
	if err != nil {
		return // 没有安装 Kueue 时静默跳过
	}
	for _, item := range list.Items {
		w := workloadInfo{
			Name: item.GetName(), Namespace: item.GetNamespace(),
			CreatedAt: item.GetCreationTimestamp().Time,
		}
		w.Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queueName")
		w.ClusterQ, _, _ = unstructured.NestedString(item.Object, "status", "clusterQueue")
		w.Conditions = parseConditions(item.Object, "status", "conditions")
		for _, c := range w.Conditions {
			if c.Type == "Admitted" && c.Status == "True" {
				w.Admitted = true
			}
			if c.Type == "QuotaReserved" && c.Status == "True" {
				w.QuotaRes = true
			}
		}
		s.Workloads = append(s.Workloads, w)
	}
}

func (c *cluster) loadSchedulerInfo(ctx context.Context, s *snapshot) {
	pods, err := c.cs.CoreV1().Pods("volcano-system").List(ctx, metav1.ListOptions{
		LabelSelector: "app=volcano-scheduler",
	})
	if err == nil {
		for _, p := range pods.Items {
			ready := false
			for _, cs := range p.Status.ContainerStatuses {
				if cs.Ready {
					ready = true
				}
			}
			s.SchedulerPods = append(s.SchedulerPods, fmt.Sprintf("%s(ready=%v)", p.Name, ready))
			if s.SchedulerVer == "" {
				s.SchedulerVer = p.Spec.Containers[0].Image
			}
		}
	}
}

// ---------------------------------------------------------------- 工具

func nodeReady(n corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func quantityGPU(rl corev1.ResourceList) int64 {
	q, ok := rl[corev1.ResourceName(gpuResource)]
	if !ok {
		return 0
	}
	return q.Value()
}

func podGPU(p corev1.Pod) int64 {
	var total int64
	for _, ctr := range p.Spec.Containers {
		if q, ok := ctr.Resources.Requests[corev1.ResourceName(gpuResource)]; ok {
			total += q.Value()
			continue
		}
		if q, ok := ctr.Resources.Limits[corev1.ResourceName(gpuResource)]; ok {
			total += q.Value()
		}
	}
	for _, ctr := range p.Spec.InitContainers {
		if q, ok := ctr.Resources.Limits[corev1.ResourceName(gpuResource)]; ok {
			if q.Value() > total {
				total = q.Value()
			}
		}
	}
	return total
}

// nestedInt64 从 unstructured 对象里取一个整数。
//
// 坑：K8s 的 ResourceList（Queue.spec.capability、PodGroup/Job 的 resources.requests 等）
// 序列化后是 **字符串**（resource.Quantity 的 JSON 形式，如 "8"），
// unstructured.NestedInt64 对字符串会失败并返回 ok=false。
// 早期版本只判断了 int64/float64，导致真实集群里所有 GPU 数字都读成 0；
// 这里补上字符串 → Quantity 的解析，并保留前两条分支兼容 CRD 里写成数字的字段
// （如 minAvailable、replicas、weight）。
func nestedInt64(obj map[string]interface{}, fields ...string) int64 {
	if v, ok, _ := unstructured.NestedInt64(obj, fields...); ok {
		return v
	}
	if v, ok, _ := unstructured.NestedFloat64(obj, fields...); ok {
		return int64(v)
	}
	if v, ok, _ := unstructured.NestedString(obj, fields...); ok && v != "" {
		if q, err := resource.ParseQuantity(v); err == nil {
			return q.Value()
		}
	}
	return 0
}

func parseConditions(obj map[string]interface{}, fields ...string) []conditionInfo {
	raw, ok, _ := unstructured.NestedSlice(obj, fields...)
	if !ok {
		return nil
	}
	var out []conditionInfo
	for _, r := range raw {
		m, ok := r.(map[string]interface{})
		if !ok {
			continue
		}
		ci := conditionInfo{}
		ci.Type, _, _ = unstructured.NestedString(m, "type")
		ci.Status, _, _ = unstructured.NestedString(m, "status")
		ci.Reason, _, _ = unstructured.NestedString(m, "reason")
		ci.Message, _, _ = unstructured.NestedString(m, "message")
		if ts, ok, _ := unstructured.NestedString(m, "lastTransitionTime"); ok {
			if t, err := time.Parse(time.RFC3339, ts); err == nil {
				ci.Since = t
			}
		}
		out = append(out, ci)
	}
	return out
}

// parseVcTasks 从 VolcanoJob 里取副本数、单 Pod 卡数、调度约束
func parseVcTasks(obj map[string]interface{}) (replicas, gpuPerPod int64, sel *metav1.LabelSelector, aff *corev1.Affinity, taints []corev1.Taint) {
	tasks, ok, _ := unstructured.NestedSlice(obj, "spec", "tasks")
	if !ok {
		return
	}
	for _, t := range tasks {
		tm, ok := t.(map[string]interface{})
		if !ok {
			continue
		}
		r := nestedInt64(tm, "replicas")
		if r == 0 {
			r = 1
		}
		var per int64
		containers, _, _ := unstructured.NestedSlice(tm, "template", "spec", "containers")
		for _, c := range containers {
			cm, ok := c.(map[string]interface{})
			if !ok {
				continue
			}
			v := nestedInt64(cm, "resources", "requests", gpuResource)
			if v == 0 {
				v = nestedInt64(cm, "resources", "limits", gpuResource)
			}
			if v > per {
				per = v
			}
		}
		replicas += r
		if per > gpuPerPod {
			gpuPerPod = per
		}
		if sel == nil && aff == nil {
			sel, aff, taints = parseSchedulingHints(tm, "template", "spec")
		}
	}
	if gpuPerPod == 0 {
		gpuPerPod = 1
	}
	return
}

func parseSchedulingHints(m map[string]interface{}, fields ...string) (*metav1.LabelSelector, *corev1.Affinity, []corev1.Taint) {
	nodeSelectorRaw, _, _ := unstructured.NestedStringMap(m, append(fields, "nodeSelector")...)
	if len(nodeSelectorRaw) > 0 {
		return &metav1.LabelSelector{MatchLabels: nodeSelectorRaw}, nil, nil
	}
	return nil, nil, nil
}

func appendUnique(list []string, v string) []string {
	for _, x := range list {
		if x == v {
			return list
		}
	}
	return append(list, v)
}
