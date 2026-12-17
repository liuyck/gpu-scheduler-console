package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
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
	// 作业对象是普通 batch/v1 Job（suspend=true），Kueue 的 in-tree 集成不认 vcjob。
	gvrBatchJob = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}
	// 配额的真身在 Kueue：ClusterQueue.nominalQuota 才是准入闸门。
	// Volcano Queue 的 capability 只是落地侧的上限，两处同名同值，由控制台同步写。
	gvrClusterQueue = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "clusterqueues"}
	gvrLocalQueue   = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "localqueues"}
)

// cqName / lqName 是「一个部门队列」在 Kueue 侧的两个对象名。
// 约定成 <前缀>-<队列名>，控制台就不必再维护一张映射表；
// 队列表的 cap 一律以 cq-<queue> 的 nominalQuota 为准，Volcano 侧只作落地上限。
func cqName(queue string) string { return "cq-" + queue }
func lqName(queue string) string { return "lq-" + queue }

// Kueue 的 Workload 在 v0.6+/v0.9+ 只 served v1beta2（v1beta1 已从 CRD 里删掉）。
// 早期版本把版本号写死成 v1beta1，结果在真实集群上 List 直接报错被静默吞掉，
// /api/meta 的 workloads 恒为 0 —— 表现为「Kueue 明明在管事，控制台什么都没看见」。
// 现在按顺序探测，哪个版本被 served 就用哪个。
var gvrWorkloadCandidates = []schema.GroupVersionResource{
	{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"},
	{Group: "kueue.x-k8s.io", Version: "v1beta1", Resource: "workloads"},
}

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
	Annotations   map[string]string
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
	Name      string
	Namespace string
	Queue     string
	Phase     string
	Kind      string // VolcanoJob / Job / PodGroup
	// Suspended 来自 batch Job 的 spec.suspend。Kueue 未准入时它为 true，Pod 根本不存在：
	// 这是「排队」和「调度不上」的分界线，必须在模型里显式带上，不能靠「Pod 数为 0」猜。
	Suspended bool
	// Paused = 「已驱逐（暂停）」：Job 挂着 suspend，且它的 Workload 被置 active=false。
	// 这个组合意味着作业既不会建 Pod、也不会再进准入队列——和「排队等配额」是两件事，
	// 界面上必须分开显示，否则用户会以为驱逐没生效（其实是驱逐后又被立刻准入占回去了）。
	Paused        bool
	Admitted      bool   // Kueue Workload 已准入（QuotaReserved/Admitted 条件为 True）
	AdmissionNote string // 未准入时 Workload condition 的原文，页面直接展示
	// AdmissionCode 是 Workload 上 QuotaReserved 条件的 reason 原文，用来区分「为什么没准入」：
	//   Suspended        → 队列被冻结（message: ClusterQueue xxx is inactive）
	//   WaitingForQuota  → 配额不够（message: insufficient unused quota for nvidia.com/gpu ...）
	// 这两件事的处置方向相反（一个是去解冻，一个是等配额/加配额），只能靠这个字段分，不能靠数字猜。
	AdmissionCode string
	// WorkloadPriority 是 Kueue Workload 上的 spec.priority —— 准入排序与抢占真正比较的就是这个数。
	// batch Job 上改 priorityClassName 不会回写到已经存在的 Workload，所以「置顶」必须直接改它；
	// 页面上的优先级也以它为准（0 表示没设，退回 PriorityClass 的值）。
	WorkloadPriority int64
	Orphan           bool   // Kind=PodGroup 且没有宿主 Job：字段无法反算，界面上必须显式标注
	PodGroup         string // 归属的 PodGroup 名（真实集群里是 "<job>-<uid>" 或 "podgroup-<uid>"）
	// PodGroupPhase 是 PodGroup.status.phase 原值（Pending/Inqueue/Running/Unknown）。
	// 与 Phase 分开存：Phase 是作业视角（batch Job 折算，含 Completed/Failed），
	// 调度事件只认 PodGroup 这一层，不能拿作业的终态去冒充调度相位。
	PodGroupPhase string
	Priority      int64
	PriorityCls   string
	MinMember     int64
	GPUPerPod     int64
	Replicas      int64
	// TargetPods 是作业声明要跑多少个 Pod（batch Job 的 parallelism/completions）。
	// Replicas 是按活着的 Pod 数出来的，短作业的 Pod 会陆续退出，数字会往下掉；
	// 判断「整组卡位是否落齐」必须拿声明值当分母，否则中途只剩 2 个 Pod 也会被当成齐了。
	TargetPods  int64
	GPUTotal    int64
	Running     int64
	Pending     int64
	Succeeded   int64
	CreatedAt   time.Time
	NodeNames   []string
	Pods        []string
	Conditions  []conditionInfo
	Selector    *metav1.LabelSelector
	Taints      []corev1.Taint
	Affinity    *corev1.Affinity
	Annotations map[string]string
	// 抢占痕迹：「被谁抢、什么时候、什么原因」唯一权威的来源是 Kueue 写在 Workload 上的
	// Evicted=True / Preempted=True 条件（k8s Event 一小时就过期，不能当账本）。
	// 早期这里只有 LastPreemptAt 一个空字段，从未赋值——所以「被抢占」这件事在页面上根本不存在，
	// 只能看到抢占之后「在等配额」，读者自然会觉得控制台把因果说反了。
	LastPreemptAt time.Time
	Preemptor     string // 抢占方队列：从 condition message 的 preemptor path 抠（/gpu-cohort/cq-dept-b → dept-b）
	PreemptReason string // condition 的 reason 原文：InCohortReclamation 等
	PreemptMsg    string

	// PodsReadyTimeout 是 Kueue waitForPodsReady 的驱逐：准入成功了，但 Pod 在 timeout 内
	// 没变 Ready（典型是 gang 组不齐 / 节点碎片），Kueue 撤准入、Job 重新 suspend、配额退回。
	// 它和「被抢占」是两回事（没人抢你，是准入后落不下去），所以单独记一份。
	PodsReadyTimeoutAt  time.Time
	PodsReadyTimeoutMsg string
}

type queueInfo struct {
	Name string
	Dept string
	// Capability 是这个队列的配额（张卡）。真身是 Kueue ClusterQueue 的 nominalQuota——
	// 准入由它把关；Volcano Queue 上同名同值的 capability 只是落地侧上限。
	Capability int64
	// BorrowingLimit 是 ClusterQueue 每个资源上的 borrowingLimit（我们不写就是 0 = 不限）。
	// 它是**借入硬顶**：nominal + borrowingLimit 就是本队列能占用的上限。
	// 页面与原因文案必须能分清「nominal 用满」和「borrowingLimit 打满」——处置方向相反。
	BorrowingLimit int64
	Allocated      int64
	Deserved       int64
	Reclaimable    bool
	State          string
	Weight         int64
	Pending        int64
	Running        int64
	Inqueue        int64
	// 以下三个来自 Kueue ClusterQueue.status，用于区分「准入排队」与「落地排队」。
	QuotaReserved int64 // flavorsReservation.total：已准入并预留的卡
	QuotaBorrowed int64 // flavorsReservation.borrowed：其中借来的部分
	Admitted      int64 // admittedWorkloads
	AdmitPending  int64 // pendingWorkloads：还在等准入的作业数
	// Shadow 表示落地层有一个同名 Volcano Queue（只提供 weight/reclaimable，不设任何配额）。
	Shadow bool
	// CreatedAt 用于队列列表排序：优先级（weight）相同时，老队列在前、新建的排最后。
	// 按名字排会让一个叫 "aaa" 的新队列插到最前面，看着像「刚建的队列顶替了 dept-a 的位置」。
	CreatedAt time.Time
}

// clusterQueueInfo 是 Kueue ClusterQueue 的读数。它就是**队列本体**：
// 页面上的「队列 / 配额 / 已用 / 借入 / 排队」全部落在这几个数字上，
// Volcano 的 Queue 只作为落地层的影子对象（gang 需要一个 queue 名可挂），不参与配额与展示口径。
type clusterQueueInfo struct {
	Name    string
	Display string // 页面展示名：annotation console.queue，缺省去掉 cq- 前缀
	Dept    string // annotation console.department
	Nominal int64
	// BorrowingLimit：资源级的借入上限（spec.resourceGroups[].flavors[].resources[].borrowingLimit）。
	// 缺省 0 表示不设上限；设了就是硬顶，nominal + borrowingLimit 是本 CQ 能占到的最大卡数。
	BorrowingLimit int64
	Reserved       int64
	Usage          int64 // flavorsUsage.total：准入层实际占用（含已准入未起来的 Pod）
	Borrowed       int64
	Admitted       int64
	Pending        int64
	Cohort         string
	StopPolicy     string    // None / Hold，冻结队列就是 Hold
	CreatedAt      time.Time // metadata.creationTimestamp：队列列表的次级排序键（新建的排最后）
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
	Name      string
	Namespace string
	Queue     string
	ClusterQ  string
	OwnerKind string
	OwnerName string
	GPU       int64
	Admitted  bool
	QuotaRes  bool
	// QuotaReason / QuotaMessage 是 QuotaReserved 条件的原文，也是「为什么没拿到配额」的唯一权威答案：
	// 冻结队列时 Kueue 写 reason=Suspended、message="ClusterQueue cq-x is inactive"；
	// 配额不够时写 reason=WaitingForQuota、message="insufficient unused quota for nvidia.com/gpu ..."。
	QuotaReason  string
	QuotaMessage string
	// Priority 是 spec.priority：Kueue 用它给 Workload 排序并决定抢占谁，是「置顶」真正的开关。
	Priority   int64
	Conditions []conditionInfo
	CreatedAt  time.Time
	Pods       []string
	// Active 是 spec.active：Kueue 的「是否允许被准入」。false = 永不进入准入队列，
	// 并且会把正在跑的作业驱逐掉（reason=Deactivated）。
	// 手动驱逐把作业停在 active=false 上，否则它会立刻被重新准入、把刚腾出来的卡再占回去。
	Active bool
}

type snapshot struct {
	At             time.Time
	Nodes          []nodeInfo
	Jobs           []jobInfo
	Queues         []queueInfo
	Pods           []podSnapshot
	Workloads      []workloadInfo
	ClusterQueues  []clusterQueueInfo
	WorkloadAPIVer string
	SchedulerVer   string
	SchedulerPods  []string
	Problems       []string
	// PriorityClasses 是 name → value 的映射。作业表要显示「生效优先级」而不是 PodGroup 上那个
	// 可能还没回写的 spec.priority：改了 priorityClassName 之后真正起作用的是 PriorityClass 的值，
	// 只读 PodGroup 会出现「置顶了但列表里还是 0」这种现象。
	PriorityClasses map[string]int64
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

	// PriorityClass 名字 → 数值。作业表显示「生效优先级」要用它：改的是 priorityClassName，
	// 真正生效的是 class 的 value，PodGroup 上的 spec.priority 只是派生值，可能滞后。
	if pcs, err := c.cs.SchedulingV1().PriorityClasses().List(ctx, metav1.ListOptions{}); err == nil {
		s.PriorityClasses = make(map[string]int64, len(pcs.Items))
		for _, pc := range pcs.Items {
			s.PriorityClasses[pc.Name] = int64(pc.Value)
		}
	} else {
		// 读不到不影响其它功能，页面退回显示 PodGroup 上的 priority
		s.Problems = append(s.Problems, "读取 PriorityClass 失败: "+err.Error())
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
			Annotations:   n.Annotations,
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
			if !podAlive(p) {
				continue
			}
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
		if p.Spec.NodeName != "" || !podAlive(p) {
			continue
		}
		s.Pods = append(s.Pods, podSnapshot{
			Name: p.Name, Namespace: p.Namespace, GPU: podGPU(p),
			Phase: string(p.Status.Phase), Job: p.Labels["volcano.sh/job-name"], CreatedAt: p.CreationTimestamp.Time,
		})
	}

	// 顺序有依赖：ClusterQueue 先读，队列视图才能用 nominalQuota 覆盖 Volcano 的 capability。
	c.loadClusterQueues(ctx, s)
	c.loadQueues(ctx, s)
	// batch/v1 Job 必须在 PodGroup 之前加载：Kueue 管控的作业是普通 batch Job，
	// 它的 PodGroup 由 volcano podgroup controller 生成（名 podgroup-<uid>）。
	// 不先加载宿主 Job，PodGroup 就只能被当成一个「没有名字的任务」输出。
	c.loadBatchJobs(ctx, s)
	c.loadJobs(ctx, s, podList.Items)
	c.loadWorkloads(ctx, s)
	c.loadSchedulerInfo(ctx, s)
	return s, nil
}

// podAlive 判断这个 Pod 还「占着卡」：已经结束（Succeeded/Failed）或正在删除（被驱逐/缩容，
// deletionTimestamp 非空）的 Pod 都不该再算进卡数。驱逐后 Job 会立刻重建同名一批 Pod，
// 旧 Pod 在 Terminating 期间与新的 Pod 并存，若都算就会把 8 卡的作业报成 16 卡。
func podAlive(p corev1.Pod) bool {
	if p.DeletionTimestamp != nil {
		return false
	}
	return p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed
}

// loadBatchJobs 采集非 Volcano 的普通 Job（最典型的是 Kueue 准入后的 batch/v1 Job）。
//
// 只收「有加速卡需求」的 Job：算力池控制台不关心调度器之外的纯 CPU 批处理，
// 否则 kube-system 里的一堆 Job 会把任务列表冲掉。
func (c *cluster) loadBatchJobs(ctx context.Context, s *snapshot) {
	list, err := c.cs.BatchV1().Jobs("").List(ctx, metav1.ListOptions{})
	if err != nil {
		s.Problems = append(s.Problems, "读取 batch/v1 Job 失败: "+err.Error())
		return
	}
	for _, it := range list.Items {
		if it.DeletionTimestamp != nil {
			continue
		}
		var gpuPerPod int64
		for _, ctr := range it.Spec.Template.Spec.Containers {
			var v int64
			if q, ok := ctr.Resources.Requests[corev1.ResourceName(gpuResource)]; ok {
				v = q.Value()
			} else if q, ok := ctr.Resources.Limits[corev1.ResourceName(gpuResource)]; ok {
				v = q.Value()
			}
			if v > gpuPerPod {
				gpuPerPod = v
			}
		}
		if gpuPerPod == 0 {
			continue
		}
		replicas := int64(1)
		if it.Spec.Parallelism != nil && *it.Spec.Parallelism > 0 {
			replicas = int64(*it.Spec.Parallelism)
		} else if it.Spec.Completions != nil && *it.Spec.Completions > 0 {
			replicas = int64(*it.Spec.Completions)
		}
		j := jobInfo{
			Name: it.Name, Namespace: it.Namespace, Kind: "Job",
			Phase: batchJobPhase(it.Status), PriorityCls: it.Spec.Template.Spec.PriorityClassName,
			Replicas: replicas, TargetPods: replicas, GPUPerPod: gpuPerPod, GPUTotal: replicas * gpuPerPod,
			Succeeded:   int64(it.Status.Succeeded),
			CreatedAt:   it.CreationTimestamp.Time,
			Annotations: it.Annotations,
		}
		if it.Spec.Suspend != nil {
			j.Suspended = *it.Spec.Suspend
		}
		// 亲和/节点约束必须从 Pod 模板读：batch Job 没有 vcjob 那种 tasks.template 层级，
		// 漏了这三行，「亲和性不满足」会被误报成「资源等待」——原因分类器读不到约束就无从判断。
		ps := it.Spec.Template.Spec
		if len(ps.NodeSelector) > 0 {
			j.Selector = &metav1.LabelSelector{MatchLabels: ps.NodeSelector}
		}
		j.Affinity = ps.Affinity
		// tolerations 与 jobInfo.Taints 不是同一种东西（前者表达「我能容忍」，后者是节点上的污点），
		// 这里不做字段映射：容量判断只需要亲和/选择器，容忍度缺失最多让候选节点偏保守（少算不算多算）。
		// Kueue 的 LocalQueue 不是 Volcano 的 Queue：作业上是 label kueue.x-k8s.io/queue-name=lq-dept-a，
		// 页面要显示的是业务队列名 dept-a，所以去掉 lq- 前缀。注解里若直接写了 Volcano 队列名优先用它。
		j.Queue = it.Annotations["volcano.sh/queue-name"]
		if j.Queue == "" {
			if lq := it.Labels["kueue.x-k8s.io/queue-name"]; lq != "" {
				j.Queue = strings.TrimPrefix(lq, "lq-")
			}
		}
		if j.Queue == "" {
			j.Queue = it.Annotations["kueue.x-k8s.io/queue-name"]
		}
		s.Jobs = append(s.Jobs, j)
	}
}

// batchJobPhase 把 Job.status 折算成与 VolcanoJob 同构的 phase 语义。
// suspend=true（Kueue 未准入 / 配额不足）必须落成 Pending，否则界面上会显示成「已调度」。
func batchJobPhase(st batchv1.JobStatus) string {
	for _, cond := range st.Conditions {
		if cond.Type == "Failed" && cond.Status == corev1.ConditionTrue {
			return "Failed"
		}
		if cond.Type == "Complete" && cond.Status == corev1.ConditionTrue {
			return "Completed"
		}
		if cond.Type == "Suspended" && cond.Status == corev1.ConditionTrue {
			return "Pending"
		}
	}
	// 注意用 ready 而不是 active：Kubernetes 的 status.active 只表示「Pod 对象已创建」，
	// 刚被 Volcano 接手、还卡在 gang 里等的 Pod 也算 active。用 active 判 Running，页面会把
	// 8 个 Pending 的 Pod 显示成「已调度」，正好把 gang 归因整段绕过去。
	if st.Ready != nil && *st.Ready > 0 {
		return "Running"
	}
	return "Pending"
}

func (c *cluster) loadClusterQueues(ctx context.Context, s *snapshot) {
	list, err := c.dyn.Resource(gvrClusterQueue).List(ctx, metav1.ListOptions{})
	if err != nil {
		// 没装 Kueue 不是错误，但要显式说出来：这时队列表只能退回 Volcano 的 capability，
		// 「准入在 Kueue」这句话在集群侧就不成立了，页面不能假装一切正常。
		s.Problems = append(s.Problems, "读取 Kueue ClusterQueue 失败（准入层不可见）: "+err.Error())
		return
	}
	for _, item := range list.Items {
		cq := parseClusterQueue(&item)
		s.ClusterQueues = append(s.ClusterQueues, cq)
	}
	sort.Slice(s.ClusterQueues, func(i, j int) bool { return s.ClusterQueues[i].Name < s.ClusterQueues[j].Name })
}

// parseClusterQueue 把 ClusterQueue 翻成内部读数。列表与按名读取共用，避免口径分叉。
func parseClusterQueue(item *unstructured.Unstructured) clusterQueueInfo {
	cq := clusterQueueInfo{Name: item.GetName()}
	cq.CreatedAt = item.GetCreationTimestamp().Time
	cq.Cohort, _, _ = unstructured.NestedString(item.Object, "spec", "cohortName")
	cq.StopPolicy, _, _ = unstructured.NestedString(item.Object, "spec", "stopPolicy")
	ann := item.GetAnnotations()
	cq.Display = ann["console.queue"]
	if cq.Display == "" {
		cq.Display = strings.TrimPrefix(cq.Name, "cq-")
	}
	cq.Dept = ann["console.department"]
	// nominalQuota 埋在 resourceGroups[].flavors[].resources[] 里，取 nvidia.com/gpu 那一项。
	if groups, ok, _ := unstructured.NestedSlice(item.Object, "spec", "resourceGroups"); ok {
		for _, raw := range groups {
			gm, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			flavors, _, _ := unstructured.NestedSlice(gm, "flavors")
			for _, fr := range flavors {
				fm, ok := fr.(map[string]interface{})
				if !ok {
					continue
				}
				res, _, _ := unstructured.NestedSlice(fm, "resources")
				for _, rr := range res {
					rm, ok := rr.(map[string]interface{})
					if !ok {
						continue
					}
					if name, _, _ := unstructured.NestedString(rm, "name"); name != gpuResource {
						continue
					}
					cq.Nominal += nestedInt64(rm, "nominalQuota")
					// 同一个 resources[] 条目上还挂着 borrowingLimit；它不是「可选美化项」，
					// 而是「这个队列最多能占多少」的另一半，原因文案靠它区分两种「配额不够」。
					cq.BorrowingLimit += nestedInt64(rm, "borrowingLimit")
				}
			}
		}
	}
	// status 里两套读数：flavorsReservation 是「已准入并预留」，flavorsUsage 是「实际占用」。
	// 准入层的账看 reservation —— 这正是 Kueue 扣配额的那一刻。
	if rs, ok, _ := unstructured.NestedSlice(item.Object, "status", "flavorsReservation"); ok {
		for _, raw := range rs {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			res, _, _ := unstructured.NestedSlice(m, "resources")
			for _, rr := range res {
				rm, ok := rr.(map[string]interface{})
				if !ok {
					continue
				}
				if name, _, _ := unstructured.NestedString(rm, "name"); name != gpuResource {
					continue
				}
				cq.Reserved += nestedInt64(rm, "total")
				cq.Borrowed += nestedInt64(rm, "borrowed")
			}
		}
	}
	cq.Admitted = nestedInt64(item.Object, "status", "admittedWorkloads")
	cq.Pending = nestedInt64(item.Object, "status", "pendingWorkloads")
	// flavorsUsage 是「实际占用」：准入层真正扣掉的卡（含已准入但 Pod 还没起来的 gang 作业）。
	// 页面「已用」用它，和「配额已被扣」这件事同义。
	if us, ok, _ := unstructured.NestedSlice(item.Object, "status", "flavorsUsage"); ok {
		for _, raw := range us {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			res, _, _ := unstructured.NestedSlice(m, "resources")
			for _, rr := range res {
				rm, ok := rr.(map[string]interface{})
				if !ok {
					continue
				}
				if name, _, _ := unstructured.NestedString(rm, "name"); name != gpuResource {
					continue
				}
				cq.Usage += nestedInt64(rm, "total")
			}
		}
	}
	return cq
}

// clusterQueueByName 供队列视图做「配额以 Kueue 为准」的覆盖。
func (s *snapshot) clusterQueueByName(name string) *clusterQueueInfo {
	for i := range s.ClusterQueues {
		if s.ClusterQueues[i].Name == name {
			return &s.ClusterQueues[i]
		}
	}
	return nil
}

// loadQueues 组出页面上的队列行。
//
// 队列本体是 **Kueue ClusterQueue**：配额（nominalQuota）、已用（flavorsUsage）、
// 借入（borrowed）、排队（pendingWorkloads）、冻结（stopPolicy）全部来自准入层，
// 和「谁被准入」是同一本账。Volcano 的 Queue 在这套设计里退化成**影子对象**：
// 只因为 PodGroup 要挂一个 queue 名、以及顺带保留 weight/reclaimable 两个调度层参数，
// 它的 capability 一律不设（那是第二道闸门，会把 Kueue 放行、靠 cohort 借来的作业挡回去）。
func (c *cluster) loadQueues(ctx context.Context, s *snapshot) {
	// 影子对象是可选信息：读不到也不影响队列列表（列表只认 CQ），只是少一列调度层参数。
	shadows := map[string]queueInfo{}
	list, err := c.dyn.Resource(gvrQueue).List(ctx, metav1.ListOptions{})
	if err != nil {
		s.Problems = append(s.Problems, "读取 Volcano Queue（落地层影子对象）失败: "+err.Error())
	} else {
		for _, item := range list.Items {
			q := parseQueue(&item)
			shadows[q.Name] = q
		}
	}

	matched := map[string]bool{}
	for _, cq := range s.ClusterQueues {
		name := cq.Display
		if name == "" {
			name = cq.Name
		}
		q := queueInfo{
			Name: name, Dept: cq.Dept,
			Capability:     cq.Nominal,
			BorrowingLimit: cq.BorrowingLimit,
			// 已用取准入层的实际占用：Kueue 扣了配额才算数（gang 卡住时也算已扣）。
			Allocated:     cq.Usage,
			QuotaReserved: cq.Reserved,
			QuotaBorrowed: cq.Borrowed,
			Admitted:      cq.Admitted,
			AdmitPending:  cq.Pending,
			State:         "Open",
			Weight:        1,
			Reclaimable:   true,
			CreatedAt:     cq.CreatedAt,
		}
		if cq.StopPolicy == "Hold" {
			q.State = "Closed"
		}
		if sh, ok := shadows[name]; ok {
			matched[name] = true
			q.Weight = sh.Weight
			q.Reclaimable = sh.Reclaimable
			q.Shadow = true
			// Volcano 侧残留的 Closed 是历史双写留下的第二把锁：现在冻结只认 stopPolicy，
			// 这边只报出来，不跟着它把队列判成冻结（否则页面会显示冻结但 Kueue 照样发配额）。
			if queueFrozen(sh.State) && cq.StopPolicy != "Hold" {
				s.Problems = append(s.Problems, fmt.Sprintf(
					"Volcano Queue %s 仍是 Closed，但 %s 的 stopPolicy=%q：冻结只认 Kueue，建议把影子队列置回 Open",
					name, cq.Name, cq.StopPolicy))
			}
		} else {
			// 影子缺失不阻断调度（Volcano 对不存在的 queue 只打一行 "does not exist, ignore it" 就跳过），
			// 但会让调度器日志持续刷告警，所以显式提示。
			s.Problems = append(s.Problems, fmt.Sprintf(
				"%s 没有同名 Volcano Queue（影子对象）：PodGroup 的 queue 会被调度器忽略并刷日志，补齐见 deploy/queues.yaml",
				cq.Name))
		}
		s.Queues = append(s.Queues, q)
	}

	// 反向孤儿：有 Volcano Queue 却没有 CQ，说明它不在准入体系里，不展示也不治理。
	for name := range shadows {
		if matched[name] || name == "root" || name == "default" {
			continue
		}
		s.Problems = append(s.Problems, fmt.Sprintf(
			"Volcano Queue %s 没有对应的 ClusterQueue：不受 Kueue 治理，也不进队列列表（如需纳管，用控制台新建同名队列）", name))
	}
	// 队列列表顺序：优先级（weight）高的在前；同优先级内按创建时间，老的在前、新建的排最后。
	// 不能按名字排：新建一个叫 "aaa" 的队列会插到 dept-a 前面，看起来像队列被顶替了。
	sort.SliceStable(s.Queues, func(i, j int) bool {
		a, b := s.Queues[i], s.Queues[j]
		if a.Weight != b.Weight {
			return a.Weight > b.Weight
		}
		// 创建时间缺失（控制器还没回填、或非真实 apiserver 的测试环境）一律当「最新」，
		// 排到有时间的队列后面——宁可让新队列垫底，也不能让它顶到第一行。
		zi, zj := a.CreatedAt.IsZero(), b.CreatedAt.IsZero()
		if zi != zj {
			return zj
		}
		if !zi && !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.Name < b.Name
	})
}

// queueFrozen 判断队列是否处于「不接收新作业」的状态。
// 只有 Closed / Closing 算冻结：新建的队列在控制器补 status 之前是 Unknown，
// 那不是冻结，按冻结处理会把「刚建好的队列」判成不可提交。
func queueFrozen(state string) bool {
	return state == "Closed" || state == "Closing"
}

// parseQueue 把 Queue 对象翻译成内部模型。抽出来是为了让「列表」与「按名读取」共用同一套解析，
// 避免刚新建/刚改完配额的队列在缓存刷新前被报成 404。
func parseQueue(item *unstructured.Unstructured) queueInfo {
	q := queueInfo{Name: item.GetName(), State: "Unknown", Weight: 1}
	q.Capability = nestedInt64(item.Object, "spec", "capability", gpuResource)
	// 不读 spec.guarantee：本项目只用一个数字表达配额（capability），
	// 平台侧的保底由「Σcapability ≤ 集群总卡数」+ reclaimable 保证，不需要再叠一层保底份额。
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
	return q
}

func (c *cluster) loadJobs(ctx context.Context, s *snapshot, allPods []corev1.Pod) {
	// 作业对象只有一种：batch/v1 Job（Kueue 准入、Volcano 落地）。
	// 早期还读 VolcanoJob，改造后提交链路只产 batch Job，两条路并存只会让「任务数」出现两套口径，
	// 所以 vcjob 的采集整段删掉：集群里即便残留 vcjob，也不进任务列表。

	// PodGroup：只作为「gang 状态 + 优先级」的补充信息归并到宿主 Job 上。
	// 归属看 ownerReferences（kind=Job, name=<job>），找不到再退回同名匹配，
	// 两者都没有才当作「无宿主 PodGroup」，并在界面上显式标注，绝不伪装成正常任务。
	pgList, err := c.dyn.Resource(gvrPodGroup).List(ctx, metav1.ListOptions{})
	if err == nil {
		for _, item := range pgList.Items {
			name := item.GetName()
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
				if s.Jobs[i].Namespace != item.GetNamespace() {
					continue
				}
				same := s.Jobs[i].Name == owner || (owner == "" && s.Jobs[i].Name == name)
				if !same {
					continue
				}
				merged = true
				s.Jobs[i].PodGroup = name
				s.Jobs[i].PodGroupPhase, _, _ = unstructured.NestedString(item.Object, "status", "phase")
				if s.Jobs[i].MinMember == 0 {
					s.Jobs[i].MinMember = nestedInt64(item.Object, "spec", "minMember")
				}
				if s.Jobs[i].Queue == "" {
					s.Jobs[i].Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queue")
				}
				if s.Jobs[i].Phase == "" {
					s.Jobs[i].Phase, _, _ = unstructured.NestedString(item.Object, "status", "phase")
				}
				if s.Jobs[i].Priority == 0 {
					s.Jobs[i].Priority = nestedInt64(item.Object, "spec", "priority")
				}
				s.Jobs[i].Conditions = append(s.Jobs[i].Conditions, parseConditions(item.Object, "status", "conditions")...)
				break
			}
			if merged {
				continue
			}
			j := jobInfo{
				Name: name, Namespace: item.GetNamespace(), Kind: "PodGroup", Orphan: true,
				PodGroup:  name,
				CreatedAt: item.GetCreationTimestamp().Time, Annotations: item.GetAnnotations(),
			}
			j.Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queue")
			j.MinMember = nestedInt64(item.Object, "spec", "minMember")
			j.Priority = nestedInt64(item.Object, "spec", "priority")
			j.Phase, _, _ = unstructured.NestedString(item.Object, "status", "phase")
			j.PodGroupPhase = j.Phase
			j.Running = nestedInt64(item.Object, "status", "running")
			j.Pending = j.MinMember - j.Running
			if j.Pending < 0 {
				// 早期版本这里会算成负数（minMember=1 / running=4 → -3），
				// 界面上出现「排队 -3 个」这种不可能的数字。排队数只能是 0 以上。
				j.Pending = 0
			}
			j.Conditions = parseConditions(item.Object, "status", "conditions")
			s.Jobs = append(s.Jobs, j)
		}
	} else {
		s.Problems = append(s.Problems, "读取 PodGroup 失败: "+err.Error())
	}

	// Pod 归属：三条路都要走一遍，因为不同控制器打的标不一样
	//   - Volcano Job 的 Pod：label volcano.sh/job-name
	//   - batch Job 的 Pod：label job-name（job controller 打）
	//   - 兜底：ownerReferences kind=Job
	// 少走任何一条，任务详情就会出现「有 Pod 在跑但任务是 0 卡、绑定节点为空」。
	podsByJob := map[string][]corev1.Pod{}
	for _, p := range allPods {
		if !podAlive(p) {
			continue
		}
		jobName := p.Labels["volcano.sh/job-name"]
		if jobName == "" {
			jobName = p.Labels["job-name"]
		}
		if jobName == "" {
			for _, ref := range p.OwnerReferences {
				if ref.Kind == "Job" {
					jobName = ref.Name
					break
				}
			}
		}
		if jobName == "" {
			continue
		}
		key := p.Namespace + "/" + jobName
		podsByJob[key] = append(podsByJob[key], p)
	}

	for i := range s.Jobs {
		key := s.Jobs[i].Namespace + "/" + s.Jobs[i].Name
		pods := podsByJob[key]
		if len(pods) == 0 {
			if s.Jobs[i].Pending < 0 {
				s.Jobs[i].Pending = 0
			}
			continue
		}
		sort.Slice(pods, func(a, b int) bool { return pods[a].Name < pods[b].Name })
		var running, pending, totalGPU, maxPer int64
		for _, p := range pods {
			s.Jobs[i].Pods = append(s.Jobs[i].Pods, p.Name)
			if p.Spec.NodeName != "" {
				s.Jobs[i].NodeNames = appendUnique(s.Jobs[i].NodeNames, p.Spec.NodeName)
			}
			g := podGPU(p)
			totalGPU += g
			if g > maxPer {
				maxPer = g
			}
			switch p.Status.Phase {
			case corev1.PodRunning:
				if p.Spec.NodeName != "" {
					running++
				}
			case corev1.PodPending:
				pending++
			}
		}
		// 副本数、单 Pod 卡数、绑定节点一律以 Pod 为准：Pod 是唯一「真的在占卡」的对象。
		s.Jobs[i].Replicas = int64(len(pods))
		if maxPer > 0 {
			s.Jobs[i].GPUPerPod = maxPer
		}
		if totalGPU > 0 {
			s.Jobs[i].GPUTotal = totalGPU
		}
		if running > 0 || pending > 0 {
			s.Jobs[i].Running = running
			s.Jobs[i].Pending = pending
		}
		if s.Jobs[i].GPUTotal == 0 {
			s.Jobs[i].GPUTotal = s.Jobs[i].Replicas * s.Jobs[i].GPUPerPod
		}
		if s.Jobs[i].Running >= s.Jobs[i].MinMember && s.Jobs[i].MinMember > 0 && s.Jobs[i].Phase == "" {
			s.Jobs[i].Phase = "Running"
		}
	}
	sort.Slice(s.Jobs, func(i, j int) bool { return s.Jobs[i].CreatedAt.After(s.Jobs[j].CreatedAt) })
}

func (c *cluster) loadWorkloads(ctx context.Context, s *snapshot) {
	var (
		list    *unstructured.UnstructuredList
		lastErr error
		usedGVR schema.GroupVersionResource
	)
	for _, gvr := range gvrWorkloadCandidates {
		l, err := c.dyn.Resource(gvr).List(ctx, metav1.ListOptions{})
		if err == nil {
			list, usedGVR = l, gvr
			break
		}
		lastErr = err
	}
	if list == nil {
		// 没装 Kueue 时两个版本都 404，属于正常情况，只记一条可读的告警，不刷屏。
		if lastErr != nil {
			s.Problems = append(s.Problems, fmt.Sprintf("Kueue Workload 不可读（尝试 %d 个版本均失败）", len(gvrWorkloadCandidates)))
		}
		return
	}
	for _, item := range list.Items {
		w := workloadInfo{
			Name: item.GetName(), Namespace: item.GetNamespace(),
			CreatedAt: item.GetCreationTimestamp().Time,
		}
		w.Queue, _, _ = unstructured.NestedString(item.Object, "spec", "queueName")
		w.Priority = nestedInt64(item.Object, "spec", "priority")
		// v1beta2 把分配结果放在 status.admission：clusterQueue 与资源用量都在这里，
		// 老版本才写 status.clusterQueue。两处都读，避免 KPI 空白。
		w.ClusterQ, _, _ = unstructured.NestedString(item.Object, "status", "admission", "clusterQueue")
		if w.ClusterQ == "" {
			w.ClusterQ, _, _ = unstructured.NestedString(item.Object, "status", "clusterQueue")
		}
		if sets, ok, _ := unstructured.NestedSlice(item.Object, "status", "admission", "podSetAssignments"); ok {
			for _, raw := range sets {
				if m, ok := raw.(map[string]interface{}); ok {
					w.GPU += nestedInt64(m, "resourceUsage", gpuResource)
				}
			}
		}
		w.Conditions = parseConditions(item.Object, "status", "conditions")
		for _, c := range w.Conditions {
			if c.Type == "Admitted" && c.Status == "True" {
				w.Admitted = true
			}
			if c.Type == "QuotaReserved" {
				if c.Status == "True" {
					w.QuotaRes = true
				}
				// 拿不到配额时 reason 才是关键：Suspended=队列冻结，WaitingForQuota=配额不足。
				if c.Reason != "" {
					w.QuotaReason = c.Reason
					w.QuotaMessage = c.Message
				}
			}
		}
		// Workload 指向的作业名写在 ownerReferences 里（batch Job / vcjob），
		// 用它把 Workload 与任务列表里的同一作业对上号。
		for _, ref := range item.GetOwnerReferences() {
			w.OwnerKind = ref.Kind
			w.OwnerName = ref.Name
			break
		}
		// 缺省视为 true（CRD 默认就填 true），只有显式 false 才是「被停用」。
		w.Active = true
		if v, ok, _ := unstructured.NestedBool(item.Object, "spec", "active"); ok {
			w.Active = v
		}
		s.Workloads = append(s.Workloads, w)
	}
	s.WorkloadAPIVer = usedGVR.Version

	// Workload 是 Kueue 的账本，作业列表是给人看的视图：把准入结论贴回每个作业，
	// 页面才能区分「还没拿到配额（suspend、0 个 Pod）」和「拿到配额但没处落（Pending）」。
	// 这两件事的处置方式完全不同，混在一起看就会得出「调度器坏了」的错误结论。
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.Kind != "Job" {
			continue
		}
		w := workloadOf(s, *j)
		if w == nil {
			continue
		}
		j.Admitted = w.Admitted
		j.AdmissionCode = w.QuotaReason
		j.WorkloadPriority = w.Priority
		// 手动驱逐后 Job 挂着 suspend、Workload 被 active=false 停用：这才是「已驱逐」。
		// 只挂 suspend 不算——那只是还没被准入（Kueue 一到有空配额就会把它拉起来）。
		j.Paused = j.Suspended && !w.Active
		if !w.Admitted {
			j.AdmissionNote = firstQuotaMessage(w)
		}
		applyPreemption(j, w)
	}
}

// applyPreemption 把「这个作业被谁抢了、什么时候」从 Workload 条件里取出来。
//
// 为什么非得读条件而不是 k8s Event：Event 只保留一小时，且 Pop 之后就不再出现在 list 里；
// Workload 的 Evicted/Preempted 条件跟着对象一直在，是唯一能追溯的账本。
// cohort 回收时 Kueue 会同时写 Evicted=True(reason=Preempted) 和 Preempted=True(reason=InCohortReclamation)，
// 两条取最近一次的时间与原文即可。
func applyPreemption(j *jobInfo, w *workloadInfo) {
	for _, c := range w.Conditions {
		// waitForPodsReady 的驱逐先单独记一笔，别混进「被抢占」的账本里。
		if c.Status == "True" && c.Type == "Evicted" && c.Reason == "PodsReadyTimeout" {
			if c.Since.After(j.PodsReadyTimeoutAt) {
				j.PodsReadyTimeoutAt = c.Since
				j.PodsReadyTimeoutMsg = c.Message
			}
			continue
		}
		if c.Status != "True" || (c.Type != "Evicted" && c.Type != "Preempted") {
			continue
		}
		if !isPreemptEviction(c.Reason, c.Message) {
			continue
		}
		if c.Since.After(j.LastPreemptAt) {
			j.LastPreemptAt = c.Since
			j.PreemptMsg = c.Message
			j.PreemptReason = c.Reason
		}
	}
	if j.PreemptMsg == "" {
		return
	}
	// Kueue 在 cohort 回收时同时写两条（Evicted/Preempted），reason 分别是 Preempted 与
	// InCohortReclamation，时间戳一模一样。取「更具体」的那个，否则文案会退化成
	// 「被更高优先级的作业抢占」——实际是同 cohort 里出借的份额被原主收回，处置完全不同。
	if strings.Contains(strings.ToLower(j.PreemptMsg), "reclamation") {
		j.PreemptReason = "InCohortReclamation"
	}
	if j.Preemptor == "" {
		j.Preemptor = preemptorQueue(j.PreemptMsg)
	}
}

// isPreemptEviction 只认「被抢走」这一类驱逐。
//
// Kueue 的 Evicted 条件不止抢占一种：PodsReadyTimeout（Pod 迟迟不就绪）、队列被停用等
// 也会把 Workload 逐出。把它们一并当成「被抢占」，页面上就会出现
// 「被队列 其他队列 抢占（PodsReadyTimeout）」这种自相矛盾的结论——实测撞到过。
func isPreemptEviction(reason, msg string) bool {
	low := strings.ToLower(reason + " " + msg)
	return strings.Contains(low, "preempt") || strings.Contains(low, "reclamation")
}

// preemptorQueue 从 Kueue 的原文里抠抢占方队列：
// "...; preemptor path: /gpu-cohort/cq-dept-b; preemptee path: /gpu-cohort/cq-dept-a"
// 取 path 的最后一段，顺手去掉 cq- 前缀，落到页面上的队列名（dept-b）。
func preemptorQueue(msg string) string {
	const marker = "preemptor path:"
	i := strings.Index(msg, marker)
	if i < 0 {
		return ""
	}
	rest := strings.TrimSpace(msg[i+len(marker):])
	if k := strings.IndexAny(rest, ";, "); k >= 0 {
		rest = rest[:k]
	}
	if k := strings.LastIndex(rest, "/"); k >= 0 {
		rest = rest[k+1:]
	}
	return strings.TrimPrefix(strings.TrimSpace(rest), "cq-")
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
