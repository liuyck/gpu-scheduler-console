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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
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
	// notReady 复刻「换主机名/重装节点后遗留的旧节点对象」：卡还在 capacity 里，但节点不 Ready。
	notReady bool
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
	pg        *unstructured.Unstructured // 同名 PodGroup：gang 形状（minMember/queue/优先级）
	job       batchv1.Job                // Kueue 接管的 batch/v1 Job
	placed    bool                       // 本场景里是否已被放上节点
	annot     map[string]string          // Job 元数据注解，测试里会改 queue 之外的东西
}

// parseJob 读「PodGroup + batch/v1 Job」这一对：gang 形状在 PodGroup 上，
// 副本数与单 Pod 卡数在 Job 上。两个对象同名，正是控制台和 deploy/demo 的约定。
func parseJob(jobObj, pgObj map[string]interface{}) jobSpec {
	jmeta := jobObj["metadata"].(map[string]interface{})
	js := jobSpec{name: jmeta["name"].(string)}
	spec := jobObj["spec"].(map[string]interface{})
	if v, ok := spec["parallelism"].(float64); ok {
		js.replicas = int64(v)
	}
	tpl, _ := spec["template"].(map[string]interface{})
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
	if js.gpuPerPod == 0 {
		js.gpuPerPod = 1
	}
	js.pg = &unstructured.Unstructured{Object: pgObj}
	pgspec, _ := pgObj["spec"].(map[string]interface{})
	js.queue, _ = pgspec["queue"].(string)
	if v, ok := pgspec["minMember"].(float64); ok {
		js.minMember = int64(v)
	}
	if js.minMember == 0 {
		js.minMember = js.replicas
	}
	queueName := ""
	if labels, ok := jmeta["labels"].(map[string]interface{}); ok {
		queueName, _ = labels["kueue.x-k8s.io/queue-name"].(string)
	}
	labels := map[string]string{"kueue.x-k8s.io/queue-name": queueName}
	// 假集群里 Kueue 不算账：夹具默认这些作业「已准入」（suspend 已被放开），
	// 于是 Pending 的任务都是「拿到了配额但落不下去」——正是配额/gang/亲和性三类归因的现场。
	// 真正要验证「等准入」的用例走 addSuspendedJob / addKueueJob，它们显式保留 suspend=true。
	suspend := false
	js.job = batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: js.name, Namespace: "gpu-pool", Labels: labels,
			UID: types.UID("uid-" + js.name),
		},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(int32(js.replicas)),
			Completions: boolToInt32Ptr(int32(js.replicas)),
			Suspend:     &suspend,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
					"scheduling.k8s.io/group-name": js.name,
				}},
				Spec: corev1.PodSpec{
					SchedulerName: "volcano",
					NodeSelector:  js.selector,
					Containers: []corev1.Container{{
						Name: "worker", Image: "busybox:1.36",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
							corev1.ResourceName(gpuResource): *resource.NewQuantity(js.gpuPerPod, resource.DecimalSI),
						}},
					}},
				},
			},
		},
	}
	// PodGroup 用 ownerReferences 指回 Job：真实集群里 PodGroup 由 podgroup controller 建，
	// 归属只能看 ownerReferences，控制台也正是这么解析的。
	_ = unstructured.SetNestedSlice(js.pg.Object, []interface{}{map[string]interface{}{
		"apiVersion": "batch/v1", "kind": "Job", "name": js.name,
		"uid": "uid-" + js.name, "controller": true,
	}}, "metadata", "ownerReferences")
	return js
}

type world struct {
	nodes     []*simNode
	pods      []corev1.Pod
	queues    []*unstructured.Unstructured
	pg        []*unstructured.Unstructured
	batchJobs []batchv1.Job
	workloads []*unstructured.Unstructured
	jobs      []jobSpec
	cqs       []*unstructured.Unstructured
}

// fixtureQuota 与真集群 ClusterQueue 的四档配额一致（deploy/kueue/10-resource-flavor-and-cq.yaml）。
var fixtureQuota = map[string]int64{"dept-a": 8, "dept-b": 4, "dept-c": 6, "dept-d": 4}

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
		docs := loadDocs(t, filepath.Join(deployDir, "demo", f))
		// 先收 PodGroup：它是 gang 形状（minMember / queue），batch Job 自己并不知道这些。
		pgByName := map[string]map[string]interface{}{}
		for _, obj := range docs {
			if obj["kind"] == "PodGroup" {
				name := obj["metadata"].(map[string]interface{})["name"].(string)
				pgByName[name] = obj
			}
		}
		for _, obj := range docs {
			if obj["kind"] != "Job" {
				continue
			}
			name := obj["metadata"].(map[string]interface{})["name"].(string)
			pg, ok := pgByName[name]
			if !ok {
				t.Fatalf("%s: 作业 %s 没有配对 PodGroup（gang 形状无处可取）", f, name)
			}
			js := parseJob(obj, pg)
			w.jobs = append(w.jobs, js)
			w.batchJobs = append(w.batchJobs, js.job)
			w.pg = append(w.pg, js.pg)
		}
	}
}

// addKueueJob 复刻真集群现场：Kueue 准入后创建的是普通 batch/v1 Job，
// 它的 PodGroup 由 volcano podgroup controller 按 Pod 注解生成（名 podgroup-<uid>，
// ownerReferences 指回 batch Job），Pod 上只有 job-name 标签、没有 volcano.sh/job-name。
//
// 这一组对象正是用户测试报告 P0-1/2/3 的现场：修复前控制台会把 PodGroup 当成任务，
// 显示 UUID 名 / replicas=0 / pending=-3 / 0 卡 / 绑定节点空，与节点页的 4+4 自相矛盾。
func (w *world) addKueueJob(t *testing.T) {
	t.Helper()
	ptr := func(v int32) *int32 { return &v }
	suspend := true

	// 已准入、4 个 Pod 跑在 node-01 / node-02 上，各 2 卡 → 共 8 卡
	admitted := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-infer-4p", Namespace: "gpu-pool",
			UID: "a12d1146-e4af-404f-9629-0e236a18a01c"},
		Spec: batchv1.JobSpec{
			Parallelism: ptr(4),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(2, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Active: 4},
	}
	over := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-overquota", Namespace: "gpu-pool", UID: "b-uid"},
		Spec: batchv1.JobSpec{
			Parallelism: ptr(8), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(2, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: "Suspended", Status: corev1.ConditionTrue}}},
	}
	w.batchJobs = append(w.batchJobs, admitted, over)

	// 4 个 Pod：只带 job-name 标签（batch job controller 的行为），不带 volcano.sh/job-name
	for i := 0; i < 4; i++ {
		node := "gpu-node-01"
		if i >= 2 {
			node = "gpu-node-02"
		}
		w.pods = append(w.pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("kueue-infer-4p-%d", i), Namespace: "gpu-pool",
				Labels: map[string]string{"job-name": "kueue-infer-4p"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "kueue-infer-4p",
					UID: "a12d1146-e4af-404f-9629-0e236a18a01c", Controller: boolPtr(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{Name: "worker",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
						corev1.ResourceName(gpuResource): *resource.NewQuantity(2, resource.DecimalSI),
					}}}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}
	for _, p := range w.pods {
		if p.Namespace == "gpu-pool" && p.Spec.NodeName != "" {
			for _, n := range w.nodes {
				if n.name == p.Spec.NodeName {
					n.used += 2
				}
			}
		}
	}

	// PodGroup：名字是 UUID 形态，归属只能看 ownerReferences
	w.pg = append(w.pg, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "PodGroup",
		"metadata": map[string]interface{}{
			"name":      "podgroup-a12d1146-e4af-404f-9629-0e236a18a01c",
			"namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "kueue-infer-4p",
				"uid": "a12d1146-e4af-404f-9629-0e236a18a01c", "controller": true,
			}},
		},
		"spec":   map[string]interface{}{"minMember": int64(1), "queue": "dept-a", "priority": int64(0)},
		"status": map[string]interface{}{"phase": "Running", "running": int64(4)},
	}})

	// Kueue Workload（v1beta2 形态，指向宿主 batch Job）
	w.workloads = append(w.workloads, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name": "job-kueue-infer-4p-abc", "namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "kueue-infer-4p",
				"uid": "a12d1146-e4af-404f-9629-0e236a18a01c", "controller": true,
			}},
		},
		"spec": map[string]interface{}{"queueName": "lq-team-a"},
		"status": map[string]interface{}{
			"clusterQueue": "cq-gpu-platform",
			"conditions": []interface{}{
				map[string]interface{}{"type": "QuotaReserved", "status": "True", "lastTransitionTime": time.Now().Format(time.RFC3339)},
				map[string]interface{}{"type": "Admitted", "status": "True", "lastTransitionTime": time.Now().Format(time.RFC3339)},
			},
		},
	}})
}

func boolPtr(b bool) *bool { return &b }

// addSuspendedJob 只加一个「Kueue 未准入、Pod 还没创建」的 batch Job：
// 它不占卡，用来验证错误语义（驱逐无 Pod 的作业要 409）与 suspend 归因。
func (w *world) addSuspendedJob(t *testing.T) {
	t.Helper()
	suspend := true
	w.batchJobs = append(w.batchJobs, batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-overquota", Namespace: "gpu-pool", UID: "c-uid"},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(8), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(2, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: "Suspended", Status: corev1.ConditionTrue}}},
	})
}

func boolToInt32Ptr(v int32) *int32 { return &v }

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
					// batch Job 的 Pod 由 job controller 打 job-name 标签；
					// 归属靠 ownerReferences 更可靠，这里两样都给上，和真集群一致。
					Labels: map[string]string{"job-name": js.name},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: js.name,
						UID: types.UID("uid-" + js.name), Controller: boolPtr(true),
					}},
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
		// batch Job 的「已调度」由 status.active 表达，和真集群一致。
		js.job.Status.Active = int32(js.replicas)
		js.placed = true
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

	// 队列 status：allocated 由「已经放好的 Pod」反推（Pending 任务不占额度）。
	// deserved 不再由测试夹具编（以前拿 guarantee 兜底）：真实集群里 proportion 只回写 root，
	// 叶子队列本来就是空的，留着 0 才是真实现场。
	alloc := map[string]int64{}
	gpuOf := map[string]int64{}
	queueOf := map[string]string{}
	for _, js := range w.jobs {
		gpuOf[js.name] = js.gpuPerPod
		queueOf[js.name] = js.queue
	}
	for _, p := range w.pods {
		job := p.Labels["job-name"]
		if job == "" {
			job = p.Labels["volcano.sh/job-name"]
		}
		alloc[queueOf[job]] += gpuOf[job]
	}
	for _, q := range w.queues {
		name := q.GetName()
		_ = unstructured.SetNestedField(q.Object, alloc[name], "status", "allocated", gpuResource)
		state := "Open"
		if frozen[name] {
			state = "Closed"
		}
		_ = unstructured.SetNestedField(q.Object, state, "spec", "state")
	}
	// Kueue 侧：配额真身。配额只住在 ClusterQueue.nominalQuota 里（Volcano Queue 不再写 capability），
	// 夹具按真集群的四档配额生成 cq-<queue>，顺带把 reservation 记成该队列已占的卡，
	// 这样页面的「已预留 / 借用」才有数可读。
	// 默认 4：夹具里新建的队列（dept-e 之类）在真实链路里也会由 ensureClusterQueue 建出同名 CQ。
	for i, q := range w.queues {
		name := q.GetName()
		// 夹具里的队列按声明顺序「依次创建」：dept-a 最早，后面越来越新。
		createdAt := time.Now().Add(-time.Duration(len(w.queues)-i) * time.Hour).Format(time.RFC3339)
		quota := int64(4)
		if v, ok := fixtureQuota[name]; ok {
			quota = v
		}
		// 队列本体是 ClusterQueue：部门名、展示名都挂在 CQ 的注解上（和 ensureClusterQueue 一致）。
		// 夹具里 Volcano Queue 只是影子对象，故把它的部门名搬到 CQ。
		dept := q.GetAnnotations()["console.department"]
		stopPolicy := "None"
		if frozen[name] {
			stopPolicy = "Hold"
		}
		cq := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata": map[string]interface{}{
				"name": cqName(name),
				// 真实 apiserver 一定回填 creationTimestamp，夹具也要有，
				// 否则队列排序退化成按名字，测不出「新建队列排最后」。
				"creationTimestamp": createdAt,
				"annotations": map[string]interface{}{
					"console.department": dept,
					"console.queue":      name,
				},
			},
			"spec": map[string]interface{}{
				"cohortName": "gpu-cohort",
				"stopPolicy": stopPolicy,
				"resourceGroups": []interface{}{map[string]interface{}{
					"coveredResources": []interface{}{gpuResource},
					"flavors": []interface{}{map[string]interface{}{
						"name": "gpu-flavor",
						"resources": []interface{}{map[string]interface{}{
							"name":         gpuResource,
							"nominalQuota": fmt.Sprintf("%d", quota),
						}},
					}},
				}},
			},
			"status": map[string]interface{}{
				"flavorsReservation": []interface{}{map[string]interface{}{
					"name": "gpu-flavor",
					"resources": []interface{}{map[string]interface{}{
						"name": gpuResource, "total": fmt.Sprintf("%d", alloc[name]), "borrowed": "0",
					}},
				}},
				// flavorsUsage 是页面「已用」的来源（准入层实际占用）。
				"flavorsUsage": []interface{}{map[string]interface{}{
					"name": "gpu-flavor",
					"resources": []interface{}{map[string]interface{}{
						"name": gpuResource, "total": fmt.Sprintf("%d", alloc[name]), "borrowed": "0",
					}},
				}},
			},
		}}
		w.cqs = append(w.cqs, cq)
	}

	var k8sObjs []runtime.Object
	k8sObjs = append(k8sObjs, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "gpu-pool"}})
	for _, n := range w.nodes {
		ready := corev1.ConditionTrue
		if n.notReady {
			ready = corev1.ConditionFalse
		}
		k8sObjs = append(k8sObjs, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: n.name, Labels: map[string]string{
				"topology.zone": n.zone, "network.class": n.net, "instance-type": "gpu-node-8x",
			}},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{corev1.ResourceName(gpuResource): *resource.NewQuantity(n.cap, resource.DecimalSI)},
				Allocatable: corev1.ResourceList{corev1.ResourceName(gpuResource): *resource.NewQuantity(n.cap, resource.DecimalSI)},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}},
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
	for i := range w.batchJobs {
		k8sObjs = append(k8sObjs, &w.batchJobs[i])
	}
	// 未调度的 Pod 也要存在：排队的任务在真实集群里就是 Pending + 无 nodeName
	for _, js := range w.jobs {
		if !js.placed {
			for r := int64(0); r < js.replicas; r++ {
				k8sObjs = append(k8sObjs, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("%s-worker-%d", js.name, r),
						Namespace: "gpu-pool",
						Labels:    map[string]string{"job-name": js.name},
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
	for _, cq := range w.cqs {
		dynObjs = append(dynObjs, cq)
		// 每个 ClusterQueue 配一个同名 LocalQueue：作业靠 label 指过来，
		// 缺了它 Kueue 不会建 Workload，控制台提交时也会直接拒绝。
		dynObjs = append(dynObjs, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata": map[string]interface{}{
				"name":      "lq-" + strings.TrimPrefix(cq.GetName(), "cq-"),
				"namespace": "gpu-pool",
			},
			"spec": map[string]interface{}{"clusterQueue": cq.GetName()},
		}})
	}
	for i := range w.batchJobs {
		k8sObjs = append(k8sObjs, &w.batchJobs[i])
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
	for _, p := range w.pg {
		// demo 里可能已经有同名 PodGroup（现在每个作业都自带一个），不能重复塞。
		if p.GetName() == pg.GetName() && p.GetNamespace() == pg.GetNamespace() {
			continue
		}
		dynObjs = append(dynObjs, p)
	}
	for _, wl := range w.workloads {
		dynObjs = append(dynObjs, wl)
	}

	// 只注册 v1beta2 的 Workload list kind：真集群就是这个样子（v1beta1 已从 CRD 删除）。
	// 如果代码又把版本写死成 v1beta1，这里的 List 会直接报错 → workloads 为 0 → 测试红。
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		gvrQueue:                 "QueueList",
		gvrVcJob:                 "JobList",
		gvrPodGroup:              "PodGroupList",
		gvrClusterQueue:          "ClusterQueueList",
		gvrLocalQueue:            "LocalQueueList",
		gvrWorkloadCandidates[0]: "WorkloadList",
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
	if qa.Capability != 8 || qa.Allocated != 8 || qa.Deserved != 0 {
		t.Fatalf("dept-a 读错了：cap=%d allocated=%d deserved=%d（应 8/8/0，叶子队列本就没有 deserved）",
			qa.Capability, qa.Allocated, qa.Deserved)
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
			_ = unstructured.SetNestedField(frozenWorld.jobs[i].pg.Object, "dept-d", "spec", "queue")
			// 作业的队列归属读的是 Kueue 的 label（lq-<queue>），只改 PodGroup 不够——
			// 真实环境下把作业挪到别的队列，就是换这个 label。
			frozenWorld.batchJobs[i].Labels["kueue.x-k8s.io/queue-name"] = "lq-dept-d"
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

// ---------------------------------------------------------------- 场景 4：Kueue 作业必须是「真实任务」

// 这一条对应测试报告 P0-1 / P0-2 / P0-3 / P1-6 / P1-7：
// 任务列表必须是宿主作业（这里是 batch Job kueue-infer-4p），字段从 Pod 实算，
// 与节点页的卡位占用完全对得上；PodGroup 不能单独冒充一个任务。
func TestLocalKueueJobModeledAsTask(t *testing.T) {
	w := newWorld(t)
	w.addKueueJob(t)
	a := newApp(w.build(t))
	s := mustSnapshot(t, a)

	var found *jobInfo
	for i := range s.Jobs {
		if s.Jobs[i].Name == "kueue-infer-4p" {
			found = &s.Jobs[i]
		}
		if strings.HasPrefix(s.Jobs[i].Name, "podgroup-") {
			t.Fatalf("PodGroup 被当成任务输出了：%s（应当归并到宿主 Job 上）", s.Jobs[i].Name)
		}
	}
	if found == nil {
		t.Fatalf("找不到 kueue-infer-4p：batch/v1 Job 没被采集，任务列表里只剩 PodGroup。实际任务：%v", jobNames(s))
	}
	if found.Kind != "Job" {
		t.Errorf("kueue-infer-4p 的类型应为 Job，实际 %q", found.Kind)
	}
	if found.Replicas != 4 || found.GPUPerPod != 2 || found.GPUTotal != 8 {
		t.Errorf("字段没从 Pod 实算：replicas=%d gpuPerPod=%d gpuTotal=%d（应 4/2/8）",
			found.Replicas, found.GPUPerPod, found.GPUTotal)
	}
	if found.Running != 4 || found.Pending != 0 {
		t.Errorf("Pod 计数错：running=%d pending=%d（应 4/0）", found.Running, found.Pending)
	}
	if len(found.NodeNames) != 2 {
		t.Errorf("绑定节点应有 2 个，实际 %v", found.NodeNames)
	}
	if found.PodGroup == "" {
		t.Errorf("PodGroup 归属丢失")
	}

	// 三页一致：**真正在占卡的任务**（有 Pod 的）卡数之和必须等于节点侧已用卡数。
	// suspend 作业的 gpuTotal 是「需求」不是「占用」，不能混进这个等式。
	var allocated, demanded, nodeUsed int64
	for _, j := range s.Jobs {
		if len(j.Pods) > 0 {
			allocated += j.GPUTotal
		} else {
			demanded += j.GPUTotal
		}
	}
	for _, n := range s.Nodes {
		nodeUsed += n.UsedGPU
	}
	if allocated != nodeUsed {
		t.Fatalf("任务页在跑任务合计 %d 卡 ≠ 节点页已用 %d 卡（验收口径：三者对不上即未完成）", allocated, nodeUsed)
	}
	if demanded != 16 {
		t.Fatalf("suspend 作业的需求卡数应为 16（8 Pod × 2 卡），实际 %d", demanded)
	}

	// suspend 的作业要说清「Kueue 还没准入」，而不是硬套一个 gang/配额结论
	rs := reasonsByJob(a)
	if got := rs["gpu-pool/kueue-overquota"]; got.Code != ReasonSuspend {
		t.Errorf("kueue-overquota 应归为 suspend，实际 %s（%s）", got.Code, got.Detail)
	}

	// Workload 必须能读到（v1beta2），这是模块 J 唯一可验收的对象
	if len(s.Workloads) != 1 || s.WorkloadAPIVer != "v1beta2" {
		t.Fatalf("Kueue Workload 没读到：count=%d apiVersion=%q（应 1 / v1beta2）", len(s.Workloads), s.WorkloadAPIVer)
	}
	if w := s.Workloads[0]; !w.Admitted || !w.QuotaRes || w.OwnerName != "kueue-infer-4p" {
		t.Errorf("Workload 解析错：%+v", w)
	}
	t.Logf("kueue-infer-4p → %d Pod × %d 卡 = %d 卡，节点 %v，PodGroup %s",
		found.Replicas, found.GPUPerPod, found.GPUTotal, found.NodeNames, found.PodGroup)
}

func jobNames(s *snapshot) []string {
	var out []string
	for _, j := range s.Jobs {
		out = append(out, j.Kind+"/"+j.Name)
	}
	return out
}

// ---------------------------------------------------------------- 场景 5：接口语义（报告 P0-4 / P1-4 / P2-2）

func TestLocalAPISemantics(t *testing.T) {
	w := newWorld(t)
	w.addJobs(t, "01-baseline.yaml", "03-gang-pending.yaml")
	w.addSuspendedJob(t)
	w.schedule(t, "ft-0918", "train-llm-01", "infer-rag-02", "feature-store", "data-prep", "debug-shell")

	a := newApp(w.build(t))
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatalf("路由: %v", err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	post := func(path, body string) (int, map[string]interface{}) {
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		var out map[string]interface{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	get := func(path string, into interface{}) int {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if into != nil && resp.StatusCode == 200 {
			if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
				t.Fatalf("GET %s: %v", path, err)
			}
		}
		return resp.StatusCode
	}

	// P0-4：非法队列状态必须 400，而不是把 Bogus 写进集群
	if code, body := post("/api/queues/dept-c/state", `{"state":"Bogus"}`); code != 400 {
		t.Fatalf("非法 state 应 400，实际 %d（%v）", code, body)
	}
	if code, _ := post("/api/queues/openMe/state", `{"state":"Closed"}`); code != 404 {
		t.Fatalf("不存在的队列应 404，实际 %d", code)
	}
	// P1-4：不存在对象的错误语义
	if code, _ := post("/api/jobs/gpu-pool/nope/evict", `{}`); code != 404 {
		t.Fatalf("驱逐不存在的任务应 404，实际 %d", code)
	}
	if code, _ := post("/api/jobs/gpu-pool/nope/priority", `{}`); code != 404 {
		t.Fatalf("置顶不存在的任务应 404，实际 %d", code)
	}
	// 没有 Pod 可删时不能报「成功删 0 个」
	if code, body := post("/api/jobs/gpu-pool/kueue-overquota/evict", `{}`); code != 409 {
		t.Fatalf("suspend 作业驱逐应 409，实际 %d（%v）", code, body)
	}

	// P2-2：queue 参数与 limit 校验
	var filtered struct {
		Jobs  []apiJob `json:"jobs"`
		Total int      `json:"total"`
	}
	if code := get("/api/jobs?queue=dept-a", &filtered); code != 200 {
		t.Fatalf("/api/jobs?queue=dept-a 返回 %d", code)
	}
	if len(filtered.Jobs) == 0 {
		t.Fatalf("dept-a 应该有任务")
	}
	for _, j := range filtered.Jobs {
		if j.Queue != "dept-a" {
			t.Fatalf("queue 过滤失效：返回了 %s 的任务 %s", j.Queue, j.Name)
		}
	}
	if code := get("/api/jobs?limit=-5", nil); code != 400 {
		t.Fatalf("limit=-5 应 400，实际 %d", code)
	}
	var limited struct {
		Jobs []apiJob `json:"jobs"`
	}
	if code := get("/api/jobs?limit=2", &limited); code != 200 || len(limited.Jobs) != 2 {
		t.Fatalf("limit=2 应返回 2 条，实际 code=%d len=%d", code, len(limited.Jobs))
	}

	// P1-6：列表与详情必须是同一套字段值（共用视图模型）
	var list struct {
		Jobs []apiJob `json:"jobs"`
	}
	get("/api/jobs", &list)
	var detail struct {
		Job apiJob `json:"job"`
	}
	if code := get("/api/jobs/gpu-pool/ft-0918", &detail); code != 200 {
		t.Fatalf("详情返回 %d", code)
	}
	for _, j := range list.Jobs {
		if j.Name != detail.Job.Name {
			continue
		}
		if j.GPUTotal != detail.Job.GPUTotal || j.GPUPerPod != detail.Job.GPUPerPod || j.Replicas != detail.Job.Replicas {
			t.Fatalf("列表与详情不一致：列表 %d 卡/%d 卡每 Pod/%d 副本，详情 %d/%d/%d",
				j.GPUTotal, j.GPUPerPod, j.Replicas, detail.Job.GPUTotal, detail.Job.GPUPerPod, detail.Job.Replicas)
		}
	}
	if detail.Job.Name != "ft-0918" || detail.Job.GPUTotal != 4 || detail.Job.GPUPerPod != 1 {
		t.Fatalf("详情字段错：name=%q gpuTotal=%d gpuPerPod=%d", detail.Job.Name, detail.Job.GPUTotal, detail.Job.GPUPerPod)
	}
	if len(detail.Job.Pods) != 4 {
		t.Fatalf("详情里应列出 4 个 Pod，实际 %v", detail.Job.Pods)
	}

	// P1-2：事件必须按时间倒序，且不能出现公元 1 年的零值时间
	var events struct {
		Events []Event `json:"events"`
	}
	get("/api/events", &events)
	for i := 1; i < len(events.Events); i++ {
		if events.Events[i].Time.After(events.Events[i-1].Time) {
			t.Fatalf("事件未按时间倒序：第 %d 条 %s 晚于第 %d 条 %s",
				i, events.Events[i].Time, i-1, events.Events[i-1].Time)
		}
	}
	for _, e := range events.Events {
		if e.Time.Year() <= 1970 {
			t.Fatalf("事件时间是零值：%s（%s）", e.Time, e.Subject)
		}
	}

	// P0-3：这一份夹具里没有 Workload（只验证「读不到 ≠ 崩」），版本探测必须能报出来
	var meta struct {
		Workloads      int    `json:"workloads"`
		WorkloadAPIVer string `json:"workloadApiVersion"`
	}
	get("/api/meta", &meta)
	if meta.Workloads != 0 || meta.WorkloadAPIVer != "v1beta2" {
		t.Fatalf("/api/meta workloads=%d apiVersion=%q（应 0 / v1beta2）", meta.Workloads, meta.WorkloadAPIVer)
	}
	var wl struct {
		Workloads []map[string]interface{} `json:"workloads"`
	}
	if code := get("/api/workloads", &wl); code != 200 || len(wl.Workloads) != 0 {
		t.Fatalf("/api/workloads 返回 %d，条目 %d", code, len(wl.Workloads))
	}

	// 新建队列 / 改配额 / 提交任务：原型里被移除的三个入口要能真的写进集群
	if code, body := post("/api/queues", `{"name":"dept-e","dept":"新业务部","capability":4}`); code != 200 {
		t.Fatalf("新建队列失败 %d（%v）", code, body)
	}
	if code, _ := post("/api/queues", `{"name":"dept-e","capability":4}`); code != 409 {
		t.Fatalf("重复建队列应 409，实际 %d", code)
	}
	if code, _ := post("/api/queues/dept-e/capability", `{"capability":6}`); code != 200 {
		t.Fatalf("改配额失败 %d", code)
	}
	if code, body := post("/api/jobs", `{"name":"demo-a","queue":"dept-e","replicas":2,"gpuPerPod":1,"minAvailable":2}`); code != 200 {
		t.Fatalf("提交任务失败 %d（%v）", code, body)
	}
	if code, _ := post("/api/jobs", `{"name":"demo-bad","queue":"dept-nope","replicas":2,"gpuPerPod":1}`); code != 404 {
		t.Fatalf("提交到不存在的队列应 404，实际 %d", code)
	}
	if code, _ := post("/api/jobs", `{"name":"demo-bad2","queue":"dept-e","replicas":0,"gpuPerPod":1}`); code != 400 {
		t.Fatalf("replicas=0 应 400，实际 %d", code)
	}
}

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
		if q.Name == "dept-a" {
			// 借用口径：只有 allocated > 配额 才算借用。这份夹具里 dept-a 有 8 卡基线作业
			// + 09-fill-22 补的 6 卡（该作业原先挂在 default 队列，去掉 default 后归到 dept-a），
			// 合计 14 卡 > 配额 8 → 借用 6 张、可借出 0。旧口径（按 deserved=4 推导）会误报。
			if q.Capability != 8 || q.Used != 14 || q.Borrowed != 6 || q.Lendable != 0 {
				t.Fatalf("dept-a 视图错：cap=%d used=%d borrowed=%d lendable=%d（应 8/14/6/0）",
					q.Capability, q.Used, q.Borrowed, q.Lendable)
			}
		}
		// 全量不变量：借用必须以 capability 为基准（原型口径），不能是 deserved。
		// 视图里只有部门队列（root 与 Volcano 的 default 已被剔除），所以这条对每一行都成立。
		wantBorrow := q.Used - q.Capability
		if wantBorrow < 0 {
			wantBorrow = 0
		}
		if q.Borrowed != wantBorrow {
			t.Fatalf("%s borrowed=%d，按 max(0, %d-%d) 应为 %d", q.Name, q.Borrowed, q.Used, q.Capability, wantBorrow)
		}
		wantLend := q.Capability - q.Used
		if wantLend < 0 {
			wantLend = 0
		}
		if q.Lendable != wantLend {
			t.Fatalf("%s lendable=%d，按 max(0, %d-%d) 应为 %d", q.Name, q.Lendable, q.Capability, q.Used, wantLend)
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

// 队列本体是 ClusterQueue：即使落地层没有同名 Volcano Queue，队列也要照常展示（并告警），
// 因为「这个队列存在」和「它的配额」由 Kueue 定义，和 Volcano 有没有影子对象无关。
func TestQueueBodyIsClusterQueue(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	// 杀掉 dept-c 的影子队列，再塞一个只有 Volcano Queue、没有 CQ 的孤儿队列
	if err := c.dyn.Resource(gvrQueue).Delete(context.Background(), "dept-c", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	orphan := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "scheduling.volcano.sh/v1beta1",
		"kind":       "Queue",
		"metadata":   map[string]interface{}{"name": "legacy-q"},
		"spec":       map[string]interface{}{"weight": int64(1)},
	}}
	if _, err := c.dyn.Resource(gvrQueue).Create(context.Background(), orphan, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	a := newApp(c)
	s := mustSnapshot(t, a)

	qc, ok := findQueue(s, "dept-c")
	if !ok {
		t.Fatalf("dept-c 有 ClusterQueue 却没出现在队列列表里（不应依赖 Volcano 影子对象）")
	}
	if qc.Capability != 6 {
		t.Fatalf("dept-c 配额应取 CQ nominalQuota=6，实际 %d", qc.Capability)
	}
	if qc.Shadow {
		t.Fatalf("dept-c 的影子队列已删除，Shadow 应为 false")
	}
	for _, q := range s.Queues {
		if q.Name == "legacy-q" {
			t.Fatalf("没有 ClusterQueue 的 Volcano Queue 不该出现在队列列表里")
		}
	}
	var missing, orphaned bool
	for _, p := range s.Problems {
		if strings.Contains(p, "cq-dept-c") && strings.Contains(p, "Volcano Queue") {
			missing = true
		}
		if strings.Contains(p, "legacy-q") && strings.Contains(p, "ClusterQueue") {
			orphaned = true
		}
	}
	if !missing || !orphaned {
		t.Fatalf("缺影子 / 孤儿队列都应进告警，实际：%v", s.Problems)
	}
}

// 冻结只认 Kueue：Volcano 影子队列上残留的 Closed 是历史双写，不能把队列判成冻结，
// 否则页面显示「冻结」而 Kueue 照样发配额。这种情况只报一条告警。
func TestFrozenComesFromStopPolicyOnly(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	// dept-b：CQ stopPolicy=None，但影子队列被写成 Closed（旧版本留下）
	if _, err := c.dyn.Resource(gvrQueue).Patch(context.Background(), "dept-b", types.MergePatchType,
		[]byte(`{"status":{"state":"Closed"}}`), metav1.PatchOptions{}, "status"); err != nil {
		t.Fatal(err)
	}
	a := newApp(c)
	s := mustSnapshot(t, a)
	qb, _ := findQueue(s, "dept-b")
	if queueFrozen(qb.State) {
		t.Fatalf("dept-b 的 CQ stopPolicy=None，不该被判成冻结（state=%q）", qb.State)
	}
	var warned bool
	for _, p := range s.Problems {
		if strings.Contains(p, "dept-b") && strings.Contains(p, "Closed") && strings.Contains(p, "stopPolicy") {
			warned = true
		}
	}
	if !warned {
		t.Fatalf("影子队列残留 Closed 应给出告警，实际：%v", s.Problems)
	}
}

// 换主机名 / 重装 k3s 会留下 NotReady 的旧节点对象：Node 名字不可改，重新注册就是新建对象，
// 老的不会自己消失，capacity 里那 8 张卡还挂着。这些节点不能进卡池——否则 3×8 卡的集群
// 会在页面上变成「6 台节点 / 48 张卡」，卡位页还多出三张永远空着的卡片。
func TestUnreadyNodesExcludedFromCardPool(t *testing.T) {
	w := newWorld(t)
	// 老名字的节点对象还在，但 kubelet 已经没了
	w.nodes = append(w.nodes,
		&simNode{name: "k3s-server", zone: "az1", net: "rdma", cap: 8, notReady: true},
		&simNode{name: "work01", zone: "az1", net: "tcp", cap: 8, notReady: true},
	)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a)

	mux, err := routes(a)
	if err != nil {
		t.Fatalf("路由: %v", err)
	}
	t.Setenv("APISERVER", "")
	srv := httptest.NewServer(mux)
	defer srv.Close()

	var web struct {
		KPI struct {
			GPU   int64 `json:"gpu"`
			Nodes int   `json:"nodes"`
			Used  int64 `json:"used"`
		} `json:"kpi"`
		Nodes    []webNode `json:"nodes"`
		Warnings []string  `json:"warnings"`
	}
	resp, err := http.Get(srv.URL + "/api/web")
	if err != nil {
		t.Fatalf("GET /api/web: %v", err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&web); err != nil {
		t.Fatalf("解析 /api/web: %v", err)
	}

	if web.KPI.GPU != 24 {
		t.Fatalf("卡池算进了 NotReady 旧节点：gpu=%d（应 24）", web.KPI.GPU)
	}
	// 夹具里另有一台 0 卡的控制面节点，同样算 Ready 节点，所以按「w.nodes + 控制面 - 2 台幽灵」比对
	if want := len(w.nodes) - 2 + 1; web.KPI.Nodes != want || len(web.Nodes) != want {
		t.Fatalf("节点数错：kpi.nodes=%d 卡位页=%d，应 %d", web.KPI.Nodes, len(web.Nodes), want)
	}
	for _, n := range web.Nodes {
		if n.Name == "k3s-server" || n.Name == "work01" {
			t.Fatalf("NotReady 节点 %s 不该出现在卡位页", n.Name)
		}
	}
	var warned bool
	for _, msg := range web.Warnings {
		if strings.Contains(msg, "NotReady") && strings.Contains(msg, "k3s-server") {
			warned = true
		}
	}
	if !warned {
		t.Fatalf("告警没提到 NotReady 旧节点，用户只会看到「卡少了」：%v", web.Warnings)
	}
}

// 机型列不能显示成发行版名字：换主机名后节点重注册，instance-type 只剩 k3s，
// 拿它当硬件型号就会出现「机型 = k3s」。
func TestNodeModelIgnoresDistroName(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	// 把 gpu-node-03 的标签改造成「只剩 k3s + gpu-type」的重注册形态
	node, err := c.cs.CoreV1().Nodes().Get(context.Background(), "gpu-node-03", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	node.Labels = map[string]string{
		"topology.zone": "az2", "network.class": "rdma",
		"node.kubernetes.io/instance-type": "k3s", "gpu-type": "t4",
	}
	if _, err := c.cs.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	a := newApp(c)
	mustSnapshot(t, a)

	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	var web struct {
		Nodes []webNode `json:"nodes"`
	}
	resp, err := http.Get(srv.URL + "/api/web")
	if err != nil {
		t.Fatalf("GET /api/web: %v", err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&web); err != nil {
		t.Fatal(err)
	}
	for _, n := range web.Nodes {
		if n.Name != "gpu-node-03" {
			continue
		}
		if strings.Contains(n.Model, "k3s") {
			t.Fatalf("机型被渲染成发行版名字：%q", n.Model)
		}
		if !strings.Contains(n.Model, "t4") {
			t.Fatalf("机型应回退到 gpu-type，实际 %q", n.Model)
		}
	}
}

// label 的 value 只能字母数字和 -_.，「Ascend 910B 64G」这种带空格的展示名只能放注解；
// 注解存在时它就是权威机型，不再拼 gpu-type 后缀（否则页面出现
// 「Ascend 910B 64G · gpu-type=a100」，和原型对不上）。
func TestNodeModelPrefersDisplayAnnotation(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	node, err := c.cs.CoreV1().Nodes().Get(context.Background(), "gpu-node-01", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	node.Annotations = map[string]string{"gpu-console/model": "Ascend 910B 64G"}
	node.Labels["gpu-type"] = "a100"
	if _, err := c.cs.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()
	var web struct {
		Nodes []webNode `json:"nodes"`
	}
	resp, err := http.Get(srv.URL + "/api/web")
	if err != nil {
		t.Fatalf("GET /api/web: %v", err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&web); err != nil {
		t.Fatal(err)
	}
	for _, n := range web.Nodes {
		if n.Name == "gpu-node-01" && n.Model != "Ascend 910B 64G" {
			t.Fatalf("注解 gpu-console/model 没生效，机型=%q", n.Model)
		}
	}
}

// 队列冻结不等于禁止提交：冻结的语义是「暂停发配额」。
// 实测（Kueue v0.21.1，CQ stopPolicy=Hold）Job 照样创建成功、Workload 立刻生成、
// QuotaReserved 停在 reason=Suspended，Job 保持 suspend 且不创建 Pod；解冻后自动准入。
// 所以提交接口必须 200，并明确告诉调用方「作业已创建、等解冻」。
func TestFrozenQueueStillAcceptsSubmit(t *testing.T) {
	w := newWorld(t)
	c := w.build(t, "dept-b") // CQ cq-dept-b stopPolicy=Hold
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	body := `{"name":"frozen-submit","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1}`
	resp, err := http.Post(srv.URL+"/api/jobs", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /api/jobs: %v", err)
	}
	defer resp.Body.Close()
	var out map[string]interface{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode != 200 {
		t.Fatalf("冻结队列提交应 200（作业照常创建），实际 %d：%v", resp.StatusCode, out)
	}
	if frozen, _ := out["frozen"].(bool); !frozen {
		t.Fatalf("返回体应带 frozen=true，实际 %v", out)
	}
	if note, _ := out["note"].(string); !strings.Contains(note, "冻结") {
		t.Fatalf("返回体 note 应说明队列已冻结，实际 %q", note)
	}

	// 作业必须真的建出来了：冻结只影响准入，不影响对象创建
	job, err := c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "frozen-submit", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("冻结队列里作业没创建出来：%v", err)
	}
	if suspend, _, _ := unstructured.NestedBool(job.Object, "spec", "suspend"); !suspend {
		t.Fatalf("作业必须以 suspend=true 交给 Kueue 管准入")
	}
	if _, err := c.dyn.Resource(gvrPodGroup).Namespace("gpu-pool").Get(context.Background(), "frozen-submit", metav1.GetOptions{}); err != nil {
		t.Fatalf("PodGroup 也应创建：%v", err)
	}
	// 队列状态仍是冻结，接口没有顺手解冻
	s := mustSnapshot(t, a)
	if qb, ok := findQueue(s, "dept-b"); !ok || !queueFrozen(qb.State) {
		t.Fatalf("提交不该改变队列冻结状态，实际 %+v", qb)
	}
}

// 置顶必须打到 Kueue 的 Workload.spec.priority（准入与抢占真正比较的值），
// 并同步 Volcano PodGroup。只改 PodGroup 的话 Workload 仍是 0，
// Kueue 照旧按 FIFO 排、也不触发抢占——实测就是这样「点了没反应」。
//
// 另外置顶的数值不是写死的 100000，而是「全集群当前最高优先级 + 1」：
// 固定写一个大数，第二次置顶就没法表示"谁更靠前"，而且一置顶就把后面的全部压死。
func TestPriorityPatchesWorkload(t *testing.T) {
	w := newWorld(t)
	w.addKueueJob(t)
	c := w.build(t)
	// Job 模板不该被碰（batch/v1 的 spec.template 不可变，服务端会拒）。
	// 这里放一份"旧值"模板，确认置顶之后它原样不动，而不是被静默改写。
	if _, err := c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Create(context.Background(),
		&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]interface{}{"name": "kueue-infer-4p", "namespace": "gpu-pool"},
			"spec": map[string]interface{}{"template": map[string]interface{}{
				"spec": map[string]interface{}{"priorityClassName": "gpu-normal"},
			}},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	top := func() (int, []string) {
		resp, err := http.Post(srv.URL+"/api/jobs/gpu-pool/kueue-infer-4p/priority",
			"application/json", strings.NewReader(`{"mode":"top"}`))
		if err != nil {
			t.Fatalf("POST priority: %v", err)
		}
		defer resp.Body.Close()
		var out struct {
			Applied []string `json:"applied"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out.Applied
	}
	wlPrio := func() int64 {
		wl, err := c.dyn.Resource(gvrWorkloadCandidates[0]).Namespace("gpu-pool").
			Get(context.Background(), "job-kueue-infer-4p-abc", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return nestedInt64(wl.Object, "spec", "priority")
	}

	// 夹具里所有 Workload 优先级都是 0 → 第一次置顶应得 0 + 1 = 1
	if code, applied := top(); code != 200 {
		t.Fatalf("置顶应 200，实际 %d（%v）", code, applied)
	}
	if p := wlPrio(); p != 1 {
		t.Fatalf("第一次置顶 Workload.spec.priority 应为 max(0)+1=1，实际 %d", p)
	}
	// 再置顶一次：此时全集群最高已经是 1，应得 2（而不是原地不动）
	if code, applied := top(); code != 200 {
		t.Fatalf("再次置顶应 200，实际 %d（%v）", code, applied)
	}
	if p := wlPrio(); p != 2 {
		t.Fatalf("再次置顶 Workload.spec.priority 应为 2，实际 %d", p)
	}
	// 承载这个动态值的 PriorityClass 并不存在：置顶只写 Workload 的数字优先级，
	// PodGroup 的 class 保持原样（PriorityClass.value 不可变，没法承载动态数字）。
	if _, err := c.cs.SchedulingV1().PriorityClasses().Get(context.Background(), "gpu-top", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("不该创建 gpu-top PriorityClass，实际 err=%v", err)
	}
	pg, err := c.dyn.Resource(gvrPodGroup).Namespace("gpu-pool").Get(context.Background(), "kueue-infer-4p", metav1.GetOptions{})
	if err == nil {
		if cls, _, _ := unstructured.NestedString(pg.Object, "spec", "priorityClassName"); cls != "" {
			t.Fatalf("置顶不该改 PodGroup 的 priorityClassName，实际 %q", cls)
		}
	} else if !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}

	// Job 模板不可变，置顶不该去动它（真集群会回 field is immutable）
	job, err := c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "kueue-infer-4p", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cls, _, _ := unstructured.NestedString(job.Object, "spec", "template", "spec", "priorityClassName")
	if cls != "gpu-normal" {
		t.Fatalf("Job 模板的 priorityClassName 不该被改，应仍为 gpu-normal，实际 %q", cls)
	}

	// 页面上的优先级要跟着变（生效值取 Workload）
	s := mustSnapshot(t, a)
	views := a.jobViews(s, map[string]reasonResult{})
	for _, v := range views {
		if v.Name == "kueue-infer-4p" && v.Priority != 2 {
			t.Fatalf("页面优先级应为 2，实际 %d", v.Priority)
		}
	}
}

// 任务列表要按「生效优先级」从高到低排，与 Kueue 的准入顺序一致；
// 优先级相同时还没结束的在前，再按创建时间新的在上。
func TestJobsSortedByPriority(t *testing.T) {
	w := newWorld(t)
	w.addKueueJob(t) // kueue-infer-4p，Workload 优先级 0
	suspend := true
	// 再加一个优先级 5000 的作业（名字排在后面，确保不是按名字/时间碰巧对上）
	w.batchJobs = append(w.batchJobs, batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "zeta-urgent", Namespace: "gpu-pool", UID: "z-uid"},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(1), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(1, resource.DecimalSI),
				}},
			}}}},
		},
	})
	w.workloads = append(w.workloads, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name": "job-zeta-urgent-zzz", "namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "zeta-urgent", "uid": "z-uid", "controller": true,
			}},
		},
		"spec": map[string]interface{}{"queueName": "lq-dept-a", "priority": int64(5000)},
		"status": map[string]interface{}{"conditions": []interface{}{
			map[string]interface{}{"type": "QuotaReserved", "status": "True", "lastTransitionTime": time.Now().Format(time.RFC3339)},
		}},
	}})

	c := w.build(t)
	a := newApp(c)
	s := mustSnapshot(t, a)
	views := a.jobViews(s, map[string]reasonResult{})
	if len(views) < 2 {
		t.Fatalf("至少要两个任务才能验证排序，实际 %d", len(views))
	}
	if views[0].Name != "zeta-urgent" {
		var order []string
		for _, v := range views {
			order = append(order, fmt.Sprintf("%s(prio=%d)", v.Name, v.Priority))
		}
		t.Fatalf("高优先级任务应排第一，实际顺序 %v", order)
	}
}

// 队列列表顺序：优先级高的在前，同优先级按创建时间（老的在前、新建的垫底）。
// 不能按名字排——新建一个叫 "aaa" 的队列会插到 dept-a 前面，看起来像队列被顶替了。
func TestNewQueueSortsLast(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 名字故意取最小的，按名字排一定会跑到最前面
	resp, err := http.Post(srv.URL+"/api/queues", "application/json", strings.NewReader(
		`{"name":"aaa-first","dept":"测试部门","capability":2,"namespace":"gpu-pool"}`))
	if err != nil {
		t.Fatalf("POST /api/queues: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("新建队列应 200，实际 %d", resp.StatusCode)
	}

	s := mustSnapshot(t, a)
	names := make([]string, 0, len(s.Queues))
	for _, q := range s.Queues {
		names = append(names, q.Name)
	}
	if len(names) == 0 || names[len(names)-1] != "aaa-first" {
		t.Fatalf("新建队列应排在最后，实际顺序：%v", names)
	}
	if names[0] == "aaa-first" {
		t.Fatalf("新建队列不能顶到第一行，实际顺序：%v", names)
	}
}

// 模拟负载的执行时长是提交参数（duration，秒，默认 120）。
// 写死长时长会让每个演示作业都变成常驻占卡对象，把卡池吃满、掩盖真实调度行为。
func TestSubmitDurationParameter(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	submit := func(body string) (int, map[string]interface{}) {
		resp, err := http.Post(srv.URL+"/api/jobs", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST /api/jobs: %v", err)
		}
		defer resp.Body.Close()
		var out map[string]interface{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	cmdOf := func(name string) (string, string) {
		job, err := c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("作业 %s 没建出来：%v", name, err)
		}
		cmd := ""
		if list, ok, _ := unstructured.NestedSlice(job.Object, "spec", "template", "spec", "containers"); ok && len(list) > 0 {
			if m, ok := list[0].(map[string]interface{}); ok {
				if c, ok, _ := unstructured.NestedStringSlice(m, "command"); ok {
					cmd = strings.Join(c, " ")
				}
			}
		}
		return cmd, job.GetAnnotations()["console.duration"]
	}

	// 默认 120 秒
	if code, body := submit(`{"name":"dur-default","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1}`); code != 200 {
		t.Fatalf("默认时长提交应 200，实际 %d（%v）", code, body)
	}
	if cmd, ann := cmdOf("dur-default"); !strings.Contains(cmd, "sleep 120") || ann != "120s" {
		t.Fatalf("默认执行时长应为 120 秒，实际 command=%q annotation=%q", cmd, ann)
	}

	// 显式指定 30 秒
	if code, body := submit(`{"name":"dur-30","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1,"duration":30}`); code != 200 {
		t.Fatalf("duration=30 提交应 200，实际 %d（%v）", code, body)
	}
	if cmd, ann := cmdOf("dur-30"); !strings.Contains(cmd, "sleep 30") || ann != "30s" {
		t.Fatalf("执行时长应取请求值 30，实际 command=%q annotation=%q", cmd, ann)
	}

	// 超范围直接 400，不写脏对象
	if code, body := submit(`{"name":"dur-bad","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1,"duration":999999}`); code != 400 {
		t.Fatalf("duration 超上限应 400，实际 %d（%v）", code, body)
	}
}

// 不指定优先级时，模板里**不能**塞 gpu-normal。
// 早期默认 gpu-normal(500)，接上 Kueue 后含义变成「新作业优先级 500 > 老作业 0」，
// 于是每提交一个作业就把已在跑的作业抢占掉，页面上看着像「一提交就踢人」。
func TestSubmitWithoutPriorityStaysFIFO(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	submit := func(body string) int {
		resp, err := http.Post(srv.URL+"/api/jobs", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST /api/jobs: %v", err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if code := submit(`{"name":"prio-none","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1}`); code != 200 {
		t.Fatalf("不指定优先级的提交应 200，实际 %d", code)
	}
	job, err := c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "prio-none", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cls, _, _ := unstructured.NestedString(job.Object, "spec", "template", "spec", "priorityClassName"); cls != "" {
		t.Fatalf("不指定优先级时模板不该有 priorityClassName，实际 %q", cls)
	}
	pg, err := c.dyn.Resource(gvrPodGroup).Namespace("gpu-pool").Get(context.Background(), "prio-none", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cls, _, _ := unstructured.NestedString(pg.Object, "spec", "priorityClassName"); cls != "" {
		t.Fatalf("不指定优先级时 PodGroup 不该有 priorityClassName，实际 %q", cls)
	}

	// 显式指定时必须写进去
	if _, err := c.cs.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-high"}, Value: 1000,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if code := submit(`{"name":"prio-high","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1,"priorityClass":"gpu-high"}`); code != 200 {
		t.Fatalf("带 gpu-high 的提交应 200，实际 %d", code)
	}
	job, err = c.dyn.Resource(gvrBatchJob).Namespace("gpu-pool").Get(context.Background(), "prio-high", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cls, _, _ := unstructured.NestedString(job.Object, "spec", "template", "spec", "priorityClassName"); cls != "gpu-high" {
		t.Fatalf("显式指定优先级应写进模板，实际 %q", cls)
	}
}

// 冻结的判据必须来自 Kueue 的 Workload condition（reason=Suspended），
// 而不是靠数字猜。实测两种 reason 互斥：冻结写 Suspended，缺配额写 WaitingForQuota，
// 喂错方向就会出现「让运维去加配额，其实是要解冻」。
func TestFrozenReasonFromWorkloadCondition(t *testing.T) {
	w := newWorld(t)
	suspend := true
	w.batchJobs = append(w.batchJobs, batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "frozen-probe", Namespace: "gpu-pool", UID: "d-uid",
			Labels: map[string]string{"kueue.x-k8s.io/queue-name": "lq-dept-b"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(1), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(1, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: "Suspended", Status: corev1.ConditionTrue}}},
	})
	w.workloads = append(w.workloads, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name": "job-frozen-probe-abc", "namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "frozen-probe", "uid": "d-uid", "controller": true,
			}},
		},
		"spec": map[string]interface{}{"queueName": "lq-dept-b"},
		"status": map[string]interface{}{"conditions": []interface{}{
			map[string]interface{}{"type": "QuotaReserved", "status": "False", "reason": "Suspended",
				"message": "ClusterQueue cq-dept-b is inactive", "lastTransitionTime": time.Now().Format(time.RFC3339)},
			map[string]interface{}{"type": "Admitted", "status": "False", "reason": "NoReservation",
				"message": "The workload has no reservation", "lastTransitionTime": time.Now().Format(time.RFC3339)},
		}},
	}})
	c := w.build(t, "dept-b")
	a := newApp(c)
	s := mustSnapshot(t, a)

	job, ok := findJob(s, "gpu-pool", "frozen-probe")
	if !ok {
		t.Fatal("作业没进快照")
	}
	res := explain(job, s)
	if res.Code != ReasonFrozen {
		t.Fatalf("QuotaReserved.reason=Suspended 应归为「队列冻结」，实际 %s：%s", res.Code, res.Detail)
	}
	if !strings.Contains(strings.Join(res.Evidence, " | "), "cq-dept-b is inactive") {
		t.Fatalf("证据里应带上 Kueue 原文，实际：%v", res.Evidence)
	}

	// 同一个作业，Kueue 改口说「配额不够」：必须改判成配额不足，而不是继续贴冻结标签
	if _, err := c.dyn.Resource(gvrWorkloadCandidates[0]).Namespace("gpu-pool").Patch(
		context.Background(), "job-frozen-probe-abc", types.MergePatchType,
		[]byte(`{"status":{"conditions":[{"type":"QuotaReserved","status":"False","reason":"WaitingForQuota","message":"insufficient unused quota for nvidia.com/gpu in flavor gpu-flavor, 2 more needed","lastTransitionTime":"2026-01-01T00:00:00Z"},{"type":"Admitted","status":"False","reason":"NoReservation","message":"The workload has no reservation","lastTransitionTime":"2026-01-01T00:00:00Z"}]}}`),
		metav1.PatchOptions{}, "status"); err != nil {
		t.Fatal(err)
	}
	s2 := mustSnapshot(t, a)
	job2, _ := findJob(s2, "gpu-pool", "frozen-probe")
	res2 := explain(job2, s2)
	if res2.Code != ReasonQuota {
		t.Fatalf("QuotaReserved.reason=WaitingForQuota 应归为「配额不足」，实际 %s：%s", res2.Code, res2.Detail)
	}
	if !strings.Contains(res2.Detail, "insufficient unused quota") {
		t.Fatalf("配额不足的 detail 应引用 Kueue 原文，实际 %q", res2.Detail)
	}
}

// 提交任务之后，页面必须能马上看到它。
// 老实现只依赖「每 interval 秒一次的后台快照 + 每 3 秒一次的页面轮询」，
// 最坏要 5 秒才出现，用户以为页面没刷新、直接手动 reload。
// 现在 handleSubmitJob 在返回 200 之前同步重扫一次，所以这里**不做任何额外快照**，
// 紧接着 GET /api/web 就应该有新作业。
func TestSubmitVisibleInWebSnapshotImmediately(t *testing.T) {
	w := newWorld(t)
	c := w.build(t)
	a := newApp(c)
	mustSnapshot(t, a)
	mux, err := routes(a)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/api/jobs", "application/json",
		strings.NewReader(`{"name":"refresh-now","queue":"dept-b","replicas":1,"gpuPerPod":1,"minAvailable":1,"duration":30}`))
	if err != nil {
		t.Fatalf("POST /api/jobs: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("提交应 200，实际 %d", resp.StatusCode)
	}

	// 注意：没有 mustSnapshot(t, a)——要验证的就是「提交自己会刷新」
	web, err := http.Get(srv.URL + "/api/web")
	if err != nil {
		t.Fatalf("GET /api/web: %v", err)
	}
	defer web.Body.Close()
	var body struct {
		Jobs []struct {
			Name  string `json:"name"`
			Queue string `json:"queue"`
		} `json:"jobs"`
	}
	if err := json.NewDecoder(web.Body).Decode(&body); err != nil {
		t.Fatalf("解析 /api/web: %v", err)
	}
	for _, j := range body.Jobs {
		if j.Name == "refresh-now" && j.Queue == "dept-b" {
			return
		}
	}
	t.Fatalf("提交后 /api/web 立刻读不到新作业 refresh-now（jobs=%d 条）", len(body.Jobs))
}

// 「被抢占」必须能成为解释，而且要以任务事件出现在时间线上。
//
// 现场：trrain-test-2 被 cq-dept-b 回收抢占（kubectl describe 里是 Preempted），
// 之后回到 suspend 等配额，控制台只报「配额不足」——因果链的第一环整个丢了，
// 用户看两边像在说两件不同的事。判据只能来自 Workload 的 Evicted/Preempted 条件：
// k8s Event 一小时就过期，不能当账本。
func TestPreemptedReasonAndEvent(t *testing.T) {
	w := newWorld(t)
	suspend := true
	w.batchJobs = append(w.batchJobs, batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "preempt-probe", Namespace: "gpu-pool", UID: "p-uid",
			Labels: map[string]string{"kueue.x-k8s.io/queue-name": "lq-dept-b"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(2), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(1, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: "Suspended", Status: corev1.ConditionTrue}}},
	})
	preemptAt := time.Now().Add(-30 * time.Minute).Truncate(time.Second)
	const preemptMsg = "Preempted to accommodate a workload (UID: 74e59945, JobUID: 219f1226) due to reclamation within the cohort; preemptor path: /gpu-cohort/cq-dept-b; preemptee path: /gpu-cohort/cq-dept-a"
	w.workloads = append(w.workloads, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name": "job-preempt-probe-abc", "namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "preempt-probe", "uid": "p-uid", "controller": true,
			}},
		},
		"spec": map[string]interface{}{"queueName": "lq-dept-b"},
		"status": map[string]interface{}{"conditions": []interface{}{
			map[string]interface{}{"type": "QuotaReserved", "status": "False", "reason": "WaitingForQuota",
				"message": "insufficient unused quota for nvidia.com/gpu in flavor gpu-flavor, 2 more needed", "lastTransitionTime": preemptAt.Format(time.RFC3339)},
			map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted",
				"message": preemptMsg, "lastTransitionTime": preemptAt.Format(time.RFC3339)},
			map[string]interface{}{"type": "Preempted", "status": "True", "reason": "InCohortReclamation",
				"message": preemptMsg, "lastTransitionTime": preemptAt.Format(time.RFC3339)},
			map[string]interface{}{"type": "Admitted", "status": "False", "reason": "NoReservation",
				"message": "The workload has no reservation", "lastTransitionTime": preemptAt.Format(time.RFC3339)},
		}},
	}})
	c := w.build(t, "dept-b")
	a := newApp(c)
	s := mustSnapshot(t, a)

	job, ok := findJob(s, "gpu-pool", "preempt-probe")
	if !ok {
		t.Fatal("作业没进快照")
	}
	if !job.LastPreemptAt.Equal(preemptAt) {
		t.Fatalf("抢占时刻应取条件里的 lastTransitionTime %s，实际 %s", preemptAt, job.LastPreemptAt)
	}
	if job.Preemptor != "dept-b" {
		t.Fatalf("抢占方应从 preemptor path 抠出 dept-b，实际 %q", job.Preemptor)
	}

	res := explain(job, s)
	if res.Code != ReasonPreempted {
		t.Fatalf("被抢占过的作业应归为「被抢占后重新排队」，实际 %s：%s", res.Code, res.Detail)
	}
	if !strings.Contains(res.Detail, "dept-b") || !strings.Contains(res.Detail, "抢占") {
		t.Fatalf("detail 要点明被谁抢走，实际 %q", res.Detail)
	}
	if !strings.Contains(strings.Join(res.Evidence, " | "), "preemptor path") {
		t.Fatalf("证据里应保留 Kueue 原文，实际 %v", res.Evidence)
	}

	// 时间线：抢占必须是任务事件，且用条件里的时刻（不是「发现它的那一刻」）
	a.diff(s)
	var hit *Event
	for _, e := range a.events.list(0) {
		if e.Source == "kueue-condition" && e.Subject == "preempt-probe" {
			ev := e
			hit = &ev
			break
		}
	}
	if hit == nil {
		t.Fatal("时间线上没有抢占事件")
	}
	if hit.Level != "err" || !strings.Contains(hit.Message, "抢占") {
		t.Fatalf("抢占事件应是 err 级并点明抢占，实际 level=%s msg=%q", hit.Level, hit.Message)
	}
	if !hit.Time.Equal(preemptAt) {
		t.Fatalf("事件时间应是真实抢占时刻 %s，实际 %s", preemptAt, hit.Time)
	}

	// 同一次抢占不能每轮 diff 都刷一遍
	before := len(a.events.list(0))
	a.diff(s)
	if after := len(a.events.list(0)); after != before {
		t.Fatalf("重复 diff 不应新增事件：%d → %d", before, after)
	}
}

// borrowLimit 打满与 nominal 用满是两种问题，处置方向相反，文案必须能分开。
func TestQuotaHeadroomDistinguishesBorrowingLimit(t *testing.T) {
	atCap := quotaHeadroom(queueInfo{Name: "dept-a", Capability: 8, BorrowingLimit: 8, Allocated: 16, QuotaBorrowed: 8})
	if !strings.Contains(atCap, "borrowingLimit") || !strings.Contains(atCap, "打满") {
		t.Fatalf("占用到 nominal+borrowingLimit 时应指出借入打满，实际 %q", atCap)
	}
	nominalOnly := quotaHeadroom(queueInfo{Name: "dept-a", Capability: 8, BorrowingLimit: 8, Allocated: 8})
	if strings.Contains(nominalOnly, "打满") || !strings.Contains(nominalOnly, "nominal") {
		t.Fatalf("只用到 nominal 时不能说借入打满，实际 %q", nominalOnly)
	}

	// 集群现在不设 borrowingLimit（以集群上限为准）：此时绝不能再出现"借入打满"这种结论，
	// 否则会让人以为被自己的队列上限挡住了，实际只是集群真的没卡。
	noCap := quotaHeadroom(queueInfo{Name: "dept-a", Capability: 8, BorrowingLimit: 0, Allocated: 24, QuotaBorrowed: 16})
	if strings.Contains(noCap, "打满") {
		t.Fatalf("未设 borrowingLimit 时不能说借入打满，实际 %q", noCap)
	}
	if !strings.Contains(noCap, "cohort") || !strings.Contains(noCap, "借用 16 张") {
		t.Fatalf("未设 borrowingLimit 时应说明上限是整个 cohort，实际 %q", noCap)
	}
}

// PodsReadyTimeout 也是 Evicted，但它不是「被抢占」。
// 早期把 Evicted=True 一律当成被抢走，页面上冒出过
// 「被队列 其他队列 抢占（PodsReadyTimeout）」这种自相矛盾的结论。
func TestPodsReadyTimeoutIsNotPreemption(t *testing.T) {
	w := newWorld(t)
	suspend := true
	w.batchJobs = append(w.batchJobs, batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "timeout-probe", Namespace: "gpu-pool", UID: "t-uid",
			Labels: map[string]string{"kueue.x-k8s.io/queue-name": "lq-dept-b"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: boolToInt32Ptr(1), Suspend: &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "worker", Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceName(gpuResource): *resource.NewQuantity(1, resource.DecimalSI),
				}},
			}}}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: "Suspended", Status: corev1.ConditionTrue}}},
	})
	w.workloads = append(w.workloads, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name": "job-timeout-probe-abc", "namespace": "gpu-pool",
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "timeout-probe", "uid": "t-uid", "controller": true,
			}},
		},
		"spec": map[string]interface{}{"queueName": "lq-dept-b"},
		"status": map[string]interface{}{"conditions": []interface{}{
			map[string]interface{}{"type": "QuotaReserved", "status": "False", "reason": "WaitingForQuota",
				"message": "insufficient unused quota for nvidia.com/gpu in flavor gpu-flavor, 1 more needed", "lastTransitionTime": time.Now().Format(time.RFC3339)},
			map[string]interface{}{"type": "Evicted", "status": "True", "reason": "PodsReadyTimeout",
				"message": "Exceeded the PodsReady timeout, 0 running pods", "lastTransitionTime": time.Now().Format(time.RFC3339)},
		}},
	}})
	c := w.build(t, "dept-b")
	a := newApp(c)
	s := mustSnapshot(t, a)

	job, ok := findJob(s, "gpu-pool", "timeout-probe")
	if !ok {
		t.Fatal("作业没进快照")
	}
	if !job.LastPreemptAt.IsZero() {
		t.Fatalf("PodsReadyTimeout 不该被记成抢占，实际抢占了 %s", job.LastPreemptAt)
	}
	if res := explain(job, s); res.Code == ReasonPreempted {
		t.Fatalf("PodsReadyTimeout 不该归为「被抢占后重新排队」，实际 %q", res.Detail)
	}
	a.diff(s)
	for _, e := range a.events.list(0) {
		if e.Source == "kueue-condition" {
			t.Fatalf("不该产生抢占事件，实际：%s", e.Message)
		}
	}
}
