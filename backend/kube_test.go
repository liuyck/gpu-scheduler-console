package main

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func resourceMustParse(s string) resource.Quantity { return resource.MustParse(s) }

// 这条测试守着本项目最容易踩的一个坑：K8s 把 ResourceList 序列化成字符串，
// 如果只用 unstructured.NestedInt64 去取 GPU 数量，真实集群里会全部读成 0，
// 界面上的队列配额、任务卡数、节点卡位都会变成 0（而且不报错，最难查）。
func TestNestedInt64ReadsQuantityString(t *testing.T) {
	obj := map[string]interface{}{
		"spec": map[string]interface{}{
			"capability": map[string]interface{}{"nvidia.com/gpu": "8"}, // Quantity → 字符串
			"weight":     int64(1),                                      // 普通整数
		},
		"status": map[string]interface{}{
			"allocated": map[string]interface{}{"nvidia.com/gpu": "6"},
			"running":   int64(4),
		},
	}

	if got := nestedInt64(obj, "spec", "capability", gpuResource); got != 8 {
		t.Fatalf("capability 应解析为 8，实际 %d", got)
	}
	if got := nestedInt64(obj, "status", "allocated", gpuResource); got != 6 {
		t.Fatalf("allocated 应解析为 6，实际 %d", got)
	}
	if got := nestedInt64(obj, "spec", "weight"); got != 1 {
		t.Fatalf("weight 应解析为 1，实际 %d", got)
	}
	if got := nestedInt64(obj, "status", "running"); got != 4 {
		t.Fatalf("running 应解析为 4，实际 %d", got)
	}
	if got := nestedInt64(obj, "spec", "not-exist"); got != 0 {
		t.Fatalf("缺失字段应为 0，实际 %d", got)
	}
}

func testSnapshot() *snapshot {
	return &snapshot{
		Nodes: []nodeInfo{
			{Name: "n1", GPU: 8, UsedGPU: 8, Ready: true, Zone: "az1", Network: "rdma"},
			{Name: "n2", GPU: 8, UsedGPU: 6, Ready: true, Zone: "az1", Network: "tcp"},
			{Name: "n3", GPU: 8, UsedGPU: 8, Ready: true, Zone: "az2", Network: "rdma"},
		},
		Queues: []queueInfo{
			{Name: "dept-a", Capability: 8, Allocated: 8, Deserved: 6, State: "Open"},
			{Name: "dept-c", Capability: 6, Allocated: 6, Deserved: 6, State: "Open"},
			{Name: "dept-d", Capability: 4, Allocated: 0, Deserved: 2, State: "Closed"},
		},
	}
}

// 四类原因必须能各自命中，且顺序不能被打破（冻结优先于一切）。
func TestExplainFourReasons(t *testing.T) {
	s := testSnapshot()

	cases := []struct {
		name string
		job  jobInfo
		want string
	}{
		{
			name: "队列冻结",
			job:  jobInfo{Name: "j1", Queue: "dept-d", MinMember: 1, Replicas: 1, GPUPerPod: 2, Phase: "Pending"},
			want: ReasonFrozen,
		},
		{
			name: "亲和性不满足",
			job: jobInfo{Name: "j2", Queue: "dept-c", MinMember: 1, Replicas: 1, GPUPerPod: 1, Phase: "Pending",
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"topology.zone": "az3"}}},
			want: ReasonAffinity,
		},
		{
			name: "gang 无法满足",
			job:  jobInfo{Name: "j3", Queue: "dept-c", MinMember: 4, Replicas: 4, GPUPerPod: 1, Phase: "Pending"},
			want: ReasonGang,
		},
		{
			name: "配额不足",
			job:  jobInfo{Name: "j4", Queue: "dept-a", MinMember: 1, Replicas: 1, GPUPerPod: 2, Phase: "Pending"},
			want: ReasonQuota,
		},
		{
			name: "资源等待（额度还有，纯碎片）",
			job:  jobInfo{Name: "j5", Queue: "dept-c", MinMember: 1, Replicas: 1, GPUPerPod: 1, Phase: "Running", Running: 1},
			want: ReasonRunning,
		},
	}

	for _, c := range cases {
		got := explain(c.job, s)
		if got.Code != c.want {
			t.Errorf("%s：期望 %s，实际 %s（detail=%s）", c.name, c.want, got.Code, got.Detail)
		}
		if len(got.Evidence) == 0 {
			t.Errorf("%s：必须带证据链，实际为空", c.name)
		}
	}
}

// gang 判定要考虑"单节点能放几个 Pod"，不能只看总量。
func TestExplainGangRespectsPerNodeCapacity(t *testing.T) {
	s := testSnapshot()
	// 空闲卡 2 张，且分别在两台机器上（n1 0 张、n2 2 张、n3 0 张）→ 4 个 1 卡 Pod 放不下
	s.Nodes[0].UsedGPU = 8
	s.Nodes[1].UsedGPU = 6
	s.Nodes[2].UsedGPU = 8
	job := jobInfo{Name: "j", Queue: "dept-c", MinMember: 4, Replicas: 4, GPUPerPod: 1, Phase: "Pending"}
	if got := explain(job, s); got.Code != ReasonGang {
		t.Fatalf("期望 gang，实际 %s", got.Code)
	}
}

// waitForPodsReady 把「准入后落不下」的作业退回队列时，原因不能再说成「等配额」——
// 配额给过又还回去了，两种处置方向完全相反。
func TestExplainPodsReadyTimeout(t *testing.T) {
	s := testSnapshot()
	job := jobInfo{Name: "j", Namespace: "gpu-pool", Kind: "Job", Queue: "dept-c", MinMember: 2, Replicas: 2, GPUPerPod: 2, Phase: "Pending",
		Suspended: true, PodsReadyTimeoutAt: time.Now().Add(-time.Minute)}
	res := explain(job, s)
	if res.Code != ReasonReadyTimeout {
		t.Fatalf("期望 %s，实际 %s（label=%s）", ReasonReadyTimeout, res.Code, res.Label)
	}
	if res.Label != "准入超时退回" {
		t.Fatalf("标签应为「准入超时退回」，实际 %q", res.Label)
	}

	// 后来又被人抢了一次：抢占更新，判定应该翻回 preempted。
	job.LastPreemptAt = time.Now()
	if got := explain(job, s); got.Code != ReasonPreempted {
		t.Fatalf("较新的抢占应盖过更早的超时退回，实际 %s", got.Code)
	}
}

func TestQuantityGPU(t *testing.T) {
	rl := corev1.ResourceList{
		corev1.ResourceName(gpuResource): resourceMustParse("8"),
	}
	if got := quantityGPU(rl); got != 8 {
		t.Fatalf("期望 8，实际 %d", got)
	}
	if got := quantityGPU(corev1.ResourceList{}); got != 0 {
		t.Fatalf("空列表期望 0，实际 %d", got)
	}
}
