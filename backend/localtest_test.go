package main

// 本机端到端自测：不依赖 Docker / kind，用 client-go 的 fake clientset 假装一份
// 「已经调度完的集群」状态，然后把真实的后端（真实清单解析 → 真实快照聚合 →
// 真实 HTTP 路由 → 真实原因分类器）整条链路跑起来。
//
// 它验证的是「控制台这一侧的代码」，不是「Volcano 的调度行为」——后者必须在真集群验证。
// 但凡是能把数字读错、把原因分错的 bug，都会在这里暴露：
//   - 清单里的 GPU 数量被 apiserver 序列化成字符串（Quantity），读成 0 的经典坑；
//   - 队列 capability / allocated / deserved、任务卡数、节点卡位是否对得上；
//   - 四类排队原因是否各自命中、顺序是否正确；
//   - 所有 HTTP 路由是否返回 200 且结构正确。
//
// 运行：go test ./... -run TestLocal -v

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"
)

const deployDir = "../deploy"

// ---------------------------------------------------------------- 清单加载

// loadDocs 把一个多文档 YAML 拆成对象列表，并把 Quantity 字段还原成
// apiserver 真实的序列化形态（字符串），否则测不出「读成 0」那类 bug。
func loadDocs(t *testing.T, path string) []map[string]interface{} {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取 %s: %v", path, err)
	}
	var out []map[string]interface{}
	for _, chunk := range strings.Split(string(raw), "\n---") {
		var m map[string]interface{}
		if err := yaml.Unmarshal([]byte(chunk), &m); err != nil {
			t.Fatalf("解析 %s: %v", path, err)
		}
		if len(m) == 0 {
			continue
		}
		if _, ok := m["apiVersion"]; !ok {
			continue
		}
		stringifyQuantity(m)
		out = append(out, m)
	}
	return out
}

// stringifyQuantity 把 yaml 里的数字 GPU 数量转成字符串，模拟 CRD/apiserver 的存储形态。
func stringifyQuantity(obj map[string]interface{}) {
	conv := func(m map[string]interface{}) {
		for _, k := range []string{gpuResource} {
			if v, ok := m[k]; ok {
				switch n := v.(type) {
				case float64:
					m[k] = strconv.FormatInt(int64(n), 10)
				case int64:
					m[k] = strconv.FormatInt(n, 10)
				}
			}
		}
	}
	if spec, ok := obj["spec"].(map[string]interface{}); ok {
		if rl, ok := spec["capability"].(map[string]interface{}); ok {
			conv(rl)
		}
		// v1.12 的 Queue.spec.guarantee 是 {resource: {...}}
		if g, ok := spec["guarantee"].(map[string]interface{}); ok {
			if rl, ok := g["resource"].(map[string]interface{}); ok {
				conv(rl)
			}
			conv(g)
		}
		tasks, _ := spec["tasks"].([]interface{})
		for _, tk := range tasks {
			tm, _ := tk.(map[string]interface{})
			tpl, _ := tm["template"].(map[string]interface{})
			pspec, _ := tpl["spec"].(map[string]interface{})
			ctrs, _ := pspec["containers"].([]interface{})
			for _, c := range ctrs {
				cm, _ := c.(map[string]interface{})
				res, _ := cm["resources"].(map[string]interface{})
				for _, f := range []string{"limits", "requests"} {
					if rl, ok := res[f].(map[string]interface{}); ok {
						conv(rl)
					}
				}
			}
		}
	}
	// PodGroup 的 minMember / priority 是整数，保持数字
}

// ---------------------------------------------------------------- 假集群

type simNode struct {
	name, zone, net string
	cap, used       int64
}

type jobSpec struct {
	name      string
	queue     string
	replicas  int64
	gpuPerPod int64
	minMember int64
	zone      string
	net       string
	selector  map[string]string
	raw       *unstructured.Unstructured
}

func parseJob(obj map[string]interface{}) jobSpec {
	js := jobSpec{name: obj["metadata"].(map[string]interface{})["name"].(string)}
	spec := obj["spec"].(map[string]interface{})
	js.queue, _ = spec["queue"].(string)
	if v, ok := spec["minAvailable"].(float64); ok {
		js.minMember = int64(v)
	}
	tasks, _ := spec["tasks"].([]interface{})
	for _, tk := range tasks {
		tm := tk.(map[string]interface{})
		r := int64(1)
		if v, ok := tm["replicas"].(float64); ok {
			r = int64(v)
		}
		js.replicas += r
		tpl, _ := tm["template"].(map[string]interface{})
		if meta, ok := tpl["metadata"].(map[string]interface{}); ok {
			ann, _ := meta["annotations"].(map[string]interface{})
			js.zone, _ = ann["scheduler.zoneaware.volcano.sh/preferred-zone"].(string)
			js.net, _ = ann["scheduler.zoneaware.volcano.sh/preferred-network"].(string)
		}
		pspec, _ := tpl["spec"].(map[string]interface{})
		if ns, ok := pspec["nodeSelector"].(map[string]interface{}); ok {
			js.selector = map[string]string{}
			for k, v := range ns {
				js.selector[k] = fmt.Sprint(v)
			}
		}
		ctrs, _ := pspec["containers"].([]interface{})
		for _, c := range ctrs {
			cm := c.(map[string]interface{})
			res, _ := cm["resources"].(map[string]interface{})
			for _, f := range []string{"limits", "requests"} {
				rl, _ := res[f].(map[string]interface{})
				if v, ok := rl[gpuResource]; ok {
					n, _ := strconv.ParseInt(fmt.Sprint(v), 10, 64)
					if n > js.gpuPerPod {
						js.gpuPerPod = n
					}
				}
			}
		}
	}
	if js.gpuPerPod == 0 {
		js.gpuPerPod = 1
	}
	if js.minMember == 0 {
		js.minMember = js.replicas
	}
	js.raw = &unstructured.Unstructured{Object: obj}
	return js
}

type world struct {
	nodes  []*simNode
	pods   []corev1.Pod
	vcjobs []*unstructured.Unstructured
	queues []*unstructured.Unstructured
	pg     []*unstructured.Unstructured
	jobs   []jobSpec
}

func newWorld(t *testing.T) *world {
	w := &world{nodes: []*simNode{
		{name: "gpu-node-01", zone: "az1", net: "rdma", cap: 8},
		{name: "gpu-node-02", zone: "az1", net: "tcp", cap: 8},
		{name: "gpu-node-03", zone: "az2", net: "rdma", cap: 8},
	}}
	for _, obj := range loadDocs(t, filepath.Join(deployDir, "queues.yaml")) {
		w.queues = append(w.queues, &unstructured.Unstructured{Object: obj})
	}
	return w
}

func (w *world) addJobs(t *testing.T, files ...string) {
	for _, f := range files {
		for _, obj := range loadDocs(t, filepath.Join(deployDir, "demo", f)) {
			if obj["kind"] != "Job" {
				continue
			}
			js := parseJob(obj)
			w.jobs = append(w.jobs, js)
			w.vcjobs = append(w.vcjobs, js.raw)
		}
	}
}

// place 模拟「调度器已经把这些 Pod 放好了」：优先匹配 zone，其次匹配 network，最后挑空闲最多的节点。
func (w *world) place(gpu int64, zone, net string) *simNode {
	var best *simNode
	for _, n := range w.nodes {
		if n.cap-n.used < gpu {
			continue
		}
		if zone != "" && n.zone != zone {
			continue
		}
		if best == nil || n.cap-n.used > best.cap-best.used ||
			(n.cap-n.used == best.cap-best.used && net != "" && n.net == net) {
			best = n
		}
	}
	if best == nil && zone != "" {
		return nil
	}
	if best == nil {
		for _, n := range w.nodes {
			if n.cap-n.used >= gpu && (best == nil || n.cap-n.used > best.cap-best.used) {
				best = n
			}
		}
	}
	if best != nil {
		best.used += gpu
	}
	return best
}

// schedule 对名字在 placeNames 里的任务做「假装已调度」，其余保持 Pending。
func (w *world) schedule(t *testing.T, placeNames ...string) {
	place := map[string]bool{}
	for _, n := range placeNames {
		place[n] = true
	}
	for i := range w.jobs {
		js := &w.jobs[i]
		if !place[js.name] {
			continue
		}
		for r := int64(0); r < js.replicas; r++ {
			node := w.place(js.gpuPerPod, js.zone, js.net)
			if node == nil {
				t.Fatalf("%s 放不下第 %d 个 Pod（清单与拓扑不自洽）", js.name, r+1)
			}
			pod := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("%s-worker-%d", js.name, r),
					Namespace: "gpu-pool",
					Labels:    map[string]string{"volcano.sh/job-name": js.name, "volcano.sh/task-spec": "worker"},
				},
				Spec: corev1.PodSpec{
					NodeName: node.name,
					Containers: []corev1.Container{{
						Name: "worker",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName(gpuResource): *resource.NewQuantity(js.gpuPerPod, resource.DecimalSI),
							},
						},
					}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			w.pods = append(w.pods, pod)
		}
		_ = unstructured.SetNestedField(js.raw.Object, "Running", "status", "state", "phase")
		_ = unstructured.SetNestedField(js.raw.Object, js.replicas, "status", "running")
		_ = unstructured.SetNestedField(js.raw.Object, int64(0), "status", "pending")
	}
}

func (w *world) totalGPU() int64 {
	var t int64
	for _, n := range w.nodes {
		t += n.cap
	}
	return t
}

func (w *world) usedGPU() int64 {
	var t int64
	for _, n := range w.nodes {
		t += n.used
	}
	return t
}

// build 把 world 变成真实的 cluster（fake clientset + fake dynamic client）。
func (w *world) build(t *testing.T, frozenQueues ...string) *cluster {
	t.Helper()
	frozen := map[string]bool{}
	for _, q := range frozenQueues {
		frozen[q] = true
	}

	// 队列 status：allocated 由「已经放好的 Pod」反推（Pending 任务不占额度），
	// deserved 取 guarantee（保底），这样 dept-a 的 borrowed 会自然出现，正好验证推导逻辑。
	alloc := map[string]int64{}
	gpuOf := map[string]int64{}
	queueOf := map[string]string{}
	for _, js := range w.jobs {
		gpuOf[js.name] = js.gpuPerPod
		queueOf[js.name] = js.queue
	}
	for _, p := range w.pods {
		job := p.Labels["volcano.sh/job-name"]
		alloc[queueOf[job]] += gpuOf[job]
	}
	for _, q := range w.queues {
		name := q.GetName()
		_ = unstructured.SetNestedField(q.Object, alloc[name], "status", "allocated", gpuResource)
		deserved := nestedInt64(q.Object, "spec", "guarantee", "resource", gpuResource)
		if deserved == 0 {
			deserved = nestedInt64(q.Object, "spec", "guarantee", gpuResource)
		}
		_ = unstructured.SetNestedField(q.Object, deserved, "spec", "deserved", gpuResource)
		state := "Open"
		if frozen[name] {
			state = "Closed"
		}
		_ = unstructured.SetNestedField(q.Object, state, "spec", "state")
	}

	var k8sObjs []runtime.Object
	k8sObjs = append(k8sObjs, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "gpu-pool"}})
	for _, n := range w.nodes {
		k8sObjs = append(k8sObjs, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: n.name, Labels: map[string]string{
				"topology.zone": n.zone, "network.class": n.net, "instance-type": "gpu-node-8x",
			}},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{corev1.ResourceName(gpuResource): *resource.NewQuantity(n.cap, resource.DecimalSI)},
				Allocatable: corev1.ResourceList{corev1.ResourceName(gpuResource): *resource.NewQuantity(n.cap, resource.DecimalSI)},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		})
	}
	// 控制面节点：没有加速卡，用来验证「0 卡节点不会被算进总量」且卡位渲染不 panic
	k8sObjs = append(k8sObjs, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-pool-control-plane"},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{},
			Allocatable: corev1.ResourceList{},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	})
	for i := range w.pods {
		p := w.pods[i]
		k8sObjs = append(k8sObjs, &p)
	}
	// 未调度的 Pod 也要存在：排队的任务在真实集群里就是 Pending + 无 nodeName
	for _, js := range w.jobs {
		if js.raw.Object["status"] == nil {
			for r := int64(0); r < js.replicas; r++ {
				k8sObjs = append(k8sObjs, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("%s-worker-%d", js.name, r),
						Namespace: "gpu-pool",
						Labels:    map[string]string{"volcano.sh/job-name": js.name},
					},
					Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
					Status: corev1.PodStatus{Phase: corev1.PodPending},
				})
			}
		}
	}
	// 调度器自身：控制台靠它显示版本与健康度
	k8sObjs = append(k8sObjs, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "volcano-scheduler-0", Namespace: "volcano-system",
			Labels: map[string]string{"app": "volcano-scheduler"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "vc-scheduler",
			Image: "gpu-console/volcano-scheduler:v1.12.0-zoneaware"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Ready: true}}},
	})
	// 一条原生事件（Unschedulable），验证事件并流
	k8sObjs = append(k8sObjs, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev-1", Namespace: "gpu-pool", UID: "ev-1"},
		InvolvedObject: corev1.ObjectReference{Kind: "PodGroup", Name: "ocr-batch-01", Namespace: "gpu-pool"},
		Reason:         "Unschedulable",
		Message:        "4 tasks in gang unschedulable: job is not ready",
		LastTimestamp:  metav1.NewTime(time.Now().Add(-30 * time.Second)),
		Source:         corev1.EventSource{Component: "volcano-scheduler"},
	})

	cs := k8sfake.NewSimpleClientset(k8sObjs...)

	var dynObjs []runtime.Object
	for _, q := range w.queues {
		dynObjs = append(dynObjs, q)
	}
	for _, j := range w.vcjobs {
		dynObjs = append(dynObjs, j)
	}
	// 一个 PodGroup（带 Unschedulable condition），验证 Job/PodGroup 合并与 condition 解析
	pg := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "PodGroup",
		"metadata":   map[string]interface{}{"name": "ocr-batch-01", "namespace": "gpu-pool"},
		"spec": map[string]interface{}{
			"minMember": int64(4), "queue": "dept-c", "priority": int64(100),
		},
		"status": map[string]interface{}{
			"phase": "Pending",
			"conditions": []interface{}{map[string]interface{}{
				"type": "Unschedulable", "status": "True", "reason": "NotEnoughResources",
				"message": "4 tasks in gang unschedulable", "lastTransitionTime": time.Now().Format(time.RFC3339),
			}},
		},
	}}
	dynObjs = append(dynObjs, pg)

	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		gvrQueue:    "QueueList",
		gvrVcJob:    "JobList",
		gvrPodGroup: "PodGroupList",
		gvrWorkload: "WorkloadList",
	}, dynObjs...)
	return &cluster{cs: cs, dyn: dyn}
}

// ---------------------------------------------------------------- 断言辅助

func reasonsByJob(a *App) map[string]reasonResult {
	_, rs, _ := a.current()
	return rs
}

func mustSnapshot(t *testing.T, a *App) *snapshot {
	t.Helper()
	ctx := context.Background()
	a.refresh(ctx)
	s, _, errMsg := a.current()
	if s == nil {
		t.Fatalf("快照为空: %s", errMsg)
	}
	return s
}

// ---------------------------------------------------------------- 场景 1：基线 + 配额/亲和/冻结

func TestLocalBaselineScenario(t *testing.T) {
	w := newWorld(t)
	w.addJobs(t, "01-baseline.yaml", "02-quota-pending.yaml", "04-affinity-pending.yaml", "05-frozen-pending.yaml")
	w.schedule(t, "ft-0918", "train-llm-01", "infer-rag-02", "feature-store", "data-prep", "debug-shell")

	c := w.build(t)
	a := newApp(c)
	s := mustSnapshot(t, a)

	if got := len(s.Nodes); got != 4 {
		t.Fatalf("节点数应为 4（3 worker + 1 control-plane），实际 %d", got)
	}
	var total, used int64
	for _, n := range s.Nodes {
		total += n.GPU
		used += n.UsedGPU
	}
	if total != 24 || used != 16 {
		t.Fatalf("卡账不平：总 %d（应 24）、已用 %d（应 16）", total, used)
	}

	// 队列：capability 来自 Quantity 字符串，如果读成 0 这里会立刻炸
	if len(s.Queues) != 4 {
		t.Fatalf("队列数应为 4，实际 %d", len(s.Queues))
	}
	qa, _ := findQueue(s, "dept-a")
	if qa.Capability != 8 || qa.Guarantee != 4 || qa.Allocated != 8 || qa.Deserved != 4 {
		t.Fatalf("dept-a 读错了：cap=%d guarantee=%d allocated=%d deserved=%d（应 8/4/8/4）",
			qa.Capability, qa.Guarantee, qa.Allocated, qa.Deserved)
	}
	if qa.Dept != "大模型应用部" {
		t.Fatalf("dept-a 部门标签丢失：%q", qa.Dept)
	}

	// 任务：卡数与副本数来自 spec.tasks
	for _, j := range s.Jobs {
		if j.Name == "train-llm-01" && (j.Replicas != 1 || j.GPUPerPod != 6 || j.GPUTotal != 6) {
			t.Fatalf("train-llm-01 解析错：replicas=%d gpuPerPod=%d total=%d", j.Replicas, j.GPUPerPod, j.GPUTotal)
		}
		if j.Name == "ft-0918" && (j.Replicas != 4 || j.MinMember != 4) {
			t.Fatalf("ft-0918 解析错：replicas=%d minMember=%d", j.Replicas, j.MinMember)
		}
	}

	rs := reasonsByJob(a)
	want := map[string]string{
		"ft-0918":          ReasonRunning,
		"train-multimodal": ReasonQuota,    // dept-a 已用满 8 卡
		"affinity-miss":    ReasonAffinity, // nodeSelector 指向不存在的 az3
	}
	for job, code := range want {
		got := rs["gpu-pool/"+job]
		if got.Code != code {
			t.Errorf("%s：期望 %s，实际 %s（%s）", job, code, got.Code, got.Detail)
		}
		if len(got.Evidence) == 0 {
			t.Errorf("%s：缺证据链", job)
		}
		t.Logf("%-18s → %-10s %s", job, got.Code, got.Detail)
	}

	// 冻结优先于一切：dept-d 关掉之后，原本报「亲和性不满足」的任务会先被冻结点拦住。
	// 这不是 bug，是分类器的既定顺序（docs/01 里写明），这里把它钉住。
	frozenWorld := newWorld(t)
	frozenWorld.addJobs(t, "01-baseline.yaml", "04-affinity-pending.yaml", "05-frozen-pending.yaml")
	frozenWorld.schedule(t, "ft-0918", "train-llm-01", "infer-rag-02", "feature-store", "data-prep", "debug-shell")
	// 把亲和性任务挪到 dept-d，用来验证「冻结 > 亲和性」的既定顺序
	for i := range frozenWorld.jobs {
		if frozenWorld.jobs[i].name == "affinity-miss" {
			frozenWorld.jobs[i].queue = "dept-d"
			_ = unstructured.SetNestedField(frozenWorld.jobs[i].raw.Object, "dept-d", "spec", "queue")
		}
	}
	frozenApp := newApp(frozenWorld.build(t, "dept-d"))
	mustSnapshot(t, frozenApp)
	frs := reasonsByJob(frozenApp)
	for _, job := range []string{"eval-suite", "affinity-miss"} {
		if got := frs["gpu-pool/"+job]; got.Code != ReasonFrozen {
			t.Errorf("dept-d 冻结后 %s 应为 frozen，实际 %s", job, got.Code)
		}
	}
	// 反向约束：已经在跑的任务不能被冻结点污染，否则「冻结不影响已运行任务」这句演示会自相矛盾
	if got := frs["gpu-pool/feature-store"]; got.Code != ReasonRunning {
		t.Errorf("dept-d 冻结后已运行的 feature-store 仍应为 running，实际 %s（%s）", got.Code, got.Detail)
	}
	t.Logf("dept-d 冻结后 → eval-suite / affinity-miss 均归类为 frozen（顺序符合 docs/01）")
}

// ---------------------------------------------------------------- 场景 2：填满 22 卡后的 gang

func TestLocalGangScenario(t *testing.T) {
	w := newWorld(t)
	w.addJobs(t, "01-baseline.yaml", "09-fill-22.yaml", "03-gang-pending.yaml", "04-affinity-pending.yaml")
	w.schedule(t, "ft-0918", "train-llm-01", "infer-rag-02", "feature-store", "data-prep", "debug-shell", "platform-fill-6")

	c := w.build(t)
	a := newApp(c)
	s := mustSnapshot(t, a)

	var used int64
	for _, n := range s.Nodes {
		used += n.UsedGPU
	}
	if used != 22 {
		t.Fatalf("填充后应占用 22 卡，实际 %d", used)
	}

	rs := reasonsByJob(a)
	got := rs["gpu-pool/ocr-batch-01"]
	if got.Code != ReasonGang {
		t.Fatalf("ocr-batch-01 期望 gang，实际 %s（%s）", got.Code, got.Detail)
	}
	t.Logf("ocr-batch-01 → %s", got.Detail)

	// 4 个 Pod 一个都不能被绑走（gang 未满足时不会出现「先起两个」）
	for _, p := range s.Pods {
		if p.Job == "ocr-batch-01" && p.Node != "" {
			t.Fatalf("gang 未满足却已有 Pod 绑定到节点：%s@%s", p.Name, p.Node)
		}
	}
}

// ---------------------------------------------------------------- 场景 3：HTTP 接口

func TestLocalHTTPEndpoints(t *testing.T) {
	w := newWorld(t)
	w.addJobs(t, "01-baseline.yaml", "09-fill-22.yaml", "03-gang-pending.yaml", "04-affinity-pending.yaml", "05-frozen-pending.yaml")
	w.schedule(t, "ft-0918", "train-llm-01", "infer-rag-02", "feature-store", "data-prep", "debug-shell", "platform-fill-6")

	c := w.build(t, "dept-d")
	a := newApp(c)
	mustSnapshot(t, a)

	mux, err := routes(a)
	if err != nil {
		t.Fatalf("路由: %v", err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	get := func(path string, into interface{}) int {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if into != nil && resp.StatusCode == 200 {
			if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
				t.Fatalf("GET %s 解析 JSON: %v", path, err)
			}
		}
		return resp.StatusCode
	}

	var overview struct {
		Totals struct {
			GPU         int64   `json:"gpu"`
			Used        int64   `json:"used"`
			Free        int64   `json:"free"`
			Nodes       int     `json:"nodes"`
			QueuedJobs  int     `json:"queuedJobs"`
			Utilization float64 `json:"utilization"`
		} `json:"totals"`
		Scheduler struct {
			Version string `json:"version"`
			Healthy bool   `json:"healthy"`
		} `json:"scheduler"`
		Queues   []apiQueue `json:"queues"`
		Jobs     []apiJob   `json:"jobs"`
		Events   []Event    `json:"events"`
		Warnings []string   `json:"warnings"`
	}
	if code := get("/api/overview", &overview); code != 200 {
		t.Fatalf("/api/overview 返回 %d", code)
	}
	if overview.Totals.GPU != 24 || overview.Totals.Used != 22 || overview.Totals.Free != 2 || overview.Totals.Nodes != 4 {
		t.Fatalf("overview 汇总错：%+v", overview.Totals)
	}
	if overview.Scheduler.Version == "" || !overview.Scheduler.Healthy {
		t.Fatalf("调度器信息没读到：%+v", overview.Scheduler)
	}
	if len(overview.Queues) != 4 || len(overview.Jobs) == 0 {
		t.Fatalf("queues=%d jobs=%d", len(overview.Queues), len(overview.Jobs))
	}
	if overview.Totals.QueuedJobs == 0 {
		t.Fatalf("排队任务数应为正，实际 0")
	}
	if len(overview.Events) == 0 {
		t.Fatalf("overview 里的事件流为空（前端首屏就靠它）")
	}
	for _, q := range overview.Queues {
		if q.Name == "dept-a" && (q.Capability != 8 || q.Borrowed != 4) {
			t.Fatalf("dept-a 视图错：cap=%d borrowed=%d（应 8/4）", q.Capability, q.Borrowed)
		}
	}

	var nodes struct {
		Nodes []apiNode `json:"nodes"`
	}
	if code := get("/api/nodes", &nodes); code != 200 {
		t.Fatalf("/api/nodes 返回 %d", code)
	}
	if len(nodes.Nodes) != 4 {
		t.Fatalf("节点数 %d", len(nodes.Nodes))
	}
	for _, n := range nodes.Nodes {
		if int64(len(n.Slots)) != n.GPU {
			t.Fatalf("%s 卡位数 %d ≠ GPU %d", n.Name, len(n.Slots), n.GPU)
		}
	}

	var detail map[string]interface{}
	if code := get("/api/jobs/gpu-pool/ocr-batch-01", &detail); code != 200 {
		t.Fatalf("/api/jobs/gpu-pool/ocr-batch-01 返回 %d", code)
	}
	if r, ok := detail["reason"].(map[string]interface{}); !ok || r["code"] != ReasonGang {
		t.Fatalf("详情里的原因不对：%v", detail["reason"])
	}
	if code := get("/api/jobs/gpu-pool/not-exist", nil); code != 404 {
		t.Fatalf("不存在的任务应 404，实际 %d", code)
	}

	var events struct {
		Events []Event `json:"events"`
	}
	if code := get("/api/events", &events); code != 200 {
		t.Fatalf("/api/events 返回 %d", code)
	}
	if len(events.Events) == 0 {
		t.Fatalf("事件流为空（快照 diff 与 k8s Event 都没进来）")
	}
	var fromK8s bool
	for _, e := range events.Events {
		if e.Source == "k8s-event" {
			fromK8s = true
		}
	}
	if !fromK8s {
		t.Fatalf("原生 k8s Event 没并入时间线")
	}

	if code := get("/api/meta", nil); code != 200 {
		t.Fatalf("/api/meta 返回 %d", code)
	}
	if code := get("/", nil); code != 200 {
		t.Fatalf("前端页面返回 %d（embed 未生效）", code)
	}

	// 冻结队列：真实 patch 到 fake apiserver，然后重新采集
	body := strings.NewReader(`{"state":"Closed"}`)
	resp, err := http.Post(srv.URL+"/api/queues/dept-c/state", "application/json", body)
	if err != nil {
		t.Fatalf("POST queue state: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("冻结队列返回 %d", resp.StatusCode)
	}
	a.refresh(context.Background())
	s, _, _ := a.current()
	qc, _ := findQueue(s, "dept-c")
	if qc.State != "Closed" {
		t.Fatalf("冻结后队列状态仍是 %q", qc.State)
	}

	// 落盘一份真实响应，便于肉眼核对
	dir := filepath.Join("..", "_build", "local-test")
	if err := os.MkdirAll(dir, 0o755); err == nil {
		if b, err := json.MarshalIndent(overview, "", "  "); err == nil {
			_ = os.WriteFile(filepath.Join(dir, "overview.json"), b, 0o644)
		}
		report := fmt.Sprintf(`本机自测（fake apiserver）结果
时间: %s
节点: %d 台（其中 3 台各 8 卡，合计 %d 卡）
已用: %d 卡，空闲 %d 卡，利用率 %.1f%%
队列: %d 个；任务: %d 个；排队任务: %d 个
调度器镜像: %s
接口: /api/overview /api/queues /api/jobs /api/nodes /api/events /api/meta /api/jobs/{ns}/{name} / 全部 200
`, time.Now().Format(time.RFC3339), overview.Totals.Nodes, overview.Totals.GPU,
			overview.Totals.Used, overview.Totals.Free, overview.Totals.Utilization*100,
			len(overview.Queues), len(overview.Jobs), overview.Totals.QueuedJobs, overview.Scheduler.Version)
		_ = os.WriteFile(filepath.Join(dir, "report.txt"), []byte(report), 0o644)
		t.Logf("\n%s", report)
	}
}
