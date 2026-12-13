# 03 · A~J 逐模块：实现、验证、边界

每段结构固定：**要求 → 实现 → 现场验证（要看到的输出）→ 边界/坑**。
命令默认在仓库根目录执行，`kubectl` 已指向 kind 集群（`scripts/up.sh` 会导出 `.run/gpu-pool.kubeconfig`）。

---

## A · 带加速卡的可用环境（≥2 worker、任务真跑、卡数不漂移）

**实现**
- kind 1 control-plane + 3 worker（`deploy/kind/cluster.yaml`），每台打 `topology.zone` / `network.class` /
  `node.kubernetes.io/instance-type=gpu-node-8x`。
- 加速卡由自研 device plugin 提供（`deploy/fake-gpu/`）：向 kubelet 注册 `nvidia.com/gpu`，
  `ListAndWatch` 返回 8 个 healthy device，`Allocate` 返回空设备（容器不需要真正的 /dev/nvidia*）。
- **明确否决 `kubectl patch node` 造假**：kubelet 每 10s 上报 `node.status`，patch 会在下一轮被覆盖，
  卡数"漂移"——这正是作业里"数量不漂移"要考的点。

**验证**
```bash
kubectl get nodes -o custom-columns='NODE:.metadata.name,GPU:.status.allocatable.nvidia\.com/gpu,ZONE:.metadata.labels.topology\.zone'
# 期望：3 台 worker 各 8，合计 24
kubectl -n kube-system get ds fake-gpu-plugin          # DESIRED 3 / READY 3
kubectl -n gpu-pool get pods -o wide | head            # 演示作业真实 Running
```

**边界**：device plugin 只声明资源、不提供设备文件，所以容器里 `nvidia-smi` 会失败——这一点在文档里写清楚，
不伪装成真卡。换真卡时只要把 DaemonSet 换成 NVIDIA 官方 plugin，其余清单不用改。

---

## B · 证明业务负载由 Volcano 调度

**实现**：所有演示作业 `spec.schedulerName: volcano`（VolcanoJob 会把它下传到 Pod）；
每个作业由 `PodGroup` 承载 gang 语义，默认调度器没有这个对象。

**验证（三条独立证据）**
```bash
kubectl -n gpu-pool get pods -o custom-columns=NAME:.metadata.name,SCHEDULER:.spec.schedulerName,NODE:.spec.nodeName
# 期望：SCHEDULER 列全是 volcano
kubectl -n gpu-pool get podgroup                 # 每个 job 一个 PG，PHASE=Running/Inqueue
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep -E 'ft-0918|zoneaware'
# 期望：allocation 日志 + zoneaware 的 placement 日志
```

**对照实验**（现场可做，默认不污染环境）：把某个 Job 的 `schedulerName` 改成 `default-scheduler` 提交，
它会没有 PodGroup、也不会被 gang 约束——反证业务确实依赖 Volcano 的能力。

---

## C · 4 个队列、配额 8/4/6/4、超额只排队

**实现**：`deploy/queues.yaml`（`capability` 硬上限 + `guarantee` 保底 + `reclaimable: true` + `weight: 1`）。
基线负载让 dept-a 正好用满 8 卡，然后提交一个 8 卡新作业。

**验证**
```bash
bash scripts/demo.sh c
kubectl get queue dept-a          # allocated 8 / capability 8
kubectl -n gpu-pool get vcjob     # train-multimodal Pending，其余 Running 不变
kubectl -n gpu-pool get podgroup train-multimodal -o yaml | grep -A6 conditions
# 期望：Unschedulable，message 指向队列资源不足
```

**边界**：`capability` 不是"预留"，别的队列空闲时本队列可以借到 capability 上沿（D 段）；
真正拦住它的是"集群还有没有空闲卡"或"capability 到顶"，两者在控制台里是不同原因。

---

## D · 借用与回收的完整往返

**实现**（`deploy/demo/06-d-borrow-base.yaml` → `07-reclaim.yaml`）
1. 铺满 24 卡：`d-a-train` 8（dept-a 满）+ `d-b-gang` 4（dept-b 满）+ `d-c-base` 2 + `d-c-borrow` 4（dept-c = 6，
   超出 guarantee 3 的 3 卡就是"借来的"）+ `d-platform` 6（default 队列）；
2. `d-reclaim` 3 卡进 dept-d（它此刻 allocated=0，低于 guarantee=2）→ **starving job** 触发 `reclaim` action，
   从 `reclaimable=true` 且超出 guarantee 的 dept-c 收卡。

**验证**
```bash
bash scripts/demo.sh d
kubectl get queue                       # 回收前 dept-c 6 / dept-d 0；回收后 dept-c 3 / dept-d 3
kubectl -n gpu-pool get pods -l volcano.sh/job-name=d-c-borrow
# 期望：部分 Pod 被删（Terminating），d-reclaim 起来
```
控制台事件时间线会同时出现三类记录：dept-c 的 Pod 被驱逐、dept-d 从 Pending→Running、队列 allocated 变化。

**边界**：具体回收几个 Pod 取决于 Volcano 当轮的 victim 选择与 job 的 `minAvailable`，
所以脚本打印**实际值**而不是断言固定数字；文档里只承诺"dept-c 的 allocated 下降、dept-d 上升"这一方向性结论。

---

## E · gang：minMember=4，只剩 2 卡时全 Pending

**实现**：`09-fill-22.yaml` 把集群填到 22/24（空闲 2 卡），再提交 4 Pod × 1 卡、`minAvailable: 4` 的
`ocr-batch-01`。gang 插件在 job 级判定：凑不齐 4 个 Pod 的落点，一个都不绑。

**验证**
```bash
bash scripts/demo.sh e
kubectl -n gpu-pool get pods -l volcano.sh/job-name=ocr-batch-01   # 0/4 Running，全部 Pending
kubectl -n gpu-pool get podgroup ocr-batch-01 -o jsonpath='{.status.conditions}'  # Unschedulable
# 对照实验：把 minAvailable 改成 2，立刻起 2 个 Pod
kubectl -n gpu-pool patch vcjob ocr-batch-01 --type=merge -p '{"spec":{"minAvailable":2}}'
```

**边界**：gang 只保证"要么全起、要么都不起"，不保证"卡在物理上连续"。连续卡是 NUMA/拓扑感知调度的事，
不在本作业范围（原型事件里写的"资源连续"是错误表述，见 docs/02 第 3 节）。

---

## F · 四类排队原因的区分

**实现**：`backend/reason.go` 的判定顺序 = 已调度 → 队列冻结 → 亲和性 → gang → 配额 → 等待。每类都带 `evidence`
（`queue.status`、`podgroup.conditions`、逐节点空闲卡列表），前端弹窗直接展示，点击可复制对应 `kubectl` 命令。

**验证**
```bash
bash scripts/demo.sh f
kubectl -n gpu-pool get podgroup
curl -s localhost:8080/api/jobs | grep -o '"name":"[^"]*"\|"reasonCode":"[^"]*"'
```
期望四类同时出现：

| 作业 | 原因 | 决定性的证据 |
|---|---|---|
| `train-multimodal` | 配额不足 | dept-a `allocated` 8 = `capability` 8 |
| `ocr-batch-01` | gang 无法满足 | `minMember` 4 > 集群空闲 2 |
| `affinity-miss` | 亲和性不满足 | `nodeSelector: topology.zone=az3`，无候选节点 |
| `eval-suite` | 队列冻结 | 队列 `status.state = Closed` |

**真集群上有一处行为差异（v1.12 实测，必须知道）**：Volcano 1.12 把队列状态校验从 Pod 创建提前到了
PodGroup 创建（准入），所以「冻结」后**新建作业会被 webhook 直接拒绝**：

```
admission webhook "validatejob.volcano.sh" denied the request:
can only submit job to queue with state `Open`, queue `dept-d` status is `Closed`
```

也就是说在这个版本上，冻结的真正语义是「新任务根本进不来」，`eval-suite` 连对象都不会存在；
控制台的 `frozen` 分类覆盖的是「关闭之前已经存在、还没入队」的残留对象。
另外 `Queue.spec.state` 在 1.12 已经不存在（CRD 里删掉了），要 patch 的是 `status` 子资源
`{"status":{"state":"Closed"}}`，写 `spec.state` 会被静默丢弃——详见 `docs/06`。

**边界**：分类器只输出**一个**结论，顺序是 已调度 → 冻结 → 亲和性 → gang → 配额（代码里最先命中的一条直接返回）。
也就是说四类原因同时成立时，你只会看到"冻结"，不会再看到"配额不足"。这是刻意的取舍：一个作业给出四种解释
等于没解释，运维需要的是"先解决哪一条"。想看全部判据可以点开 evidence 列表，里面的原始字段足够现场复核。

因为这个顺序，`04-affinity-pending.yaml` 特意放在 `dept-c` 而**不是** `dept-d`：F 段后半会用 `dept-d`
演示队列冻结，如果亲和性任务也在 `dept-d`，冻结一旦生效它就会被归类成"冻结"，现场就看不到亲和性那条结论了。
这条优先级顺序在 `backend/localtest_test.go` 里有断言（把亲和性任务挪进已冻结队列，期望输出 frozen）。

---

## G · 置顶 / 驱逐 / 冻结三项手动干预

三项都通过**控制台的真实 API** 执行（不是模拟按钮），用 `curl` 也能复现：

```bash
# ① 置顶：改 PodGroup 优先级 + job 的 priorityClassName
curl -X POST localhost:8080/api/jobs/gpu-pool/g-low-2/priority -d '{"priorityClass":"gpu-urgent"}'
# ② 驱逐：删该作业的 Pod，由 controller 重建后重新排队
curl -X POST localhost:8080/api/jobs/gpu-pool/d-c-borrow/evict
# ③ 冻结：patch Queue 的 status 子资源（v1.12 起 spec.state 已移除）
curl -X POST localhost:8080/api/queues/dept-c/state -d '{"state":"Closed"}'
```

**验证思路**（`bash scripts/demo.sh g` 自动跑）
1. 集群满负荷，`g-low-1` / `g-low-2` 都在排队；
2. 置顶 `g-low-2`，然后删掉一个填充 Pod 腾出 1 张卡 → **拿到卡的是 g-low-2，不是 g-low-1**；
3. 驱逐 `d-c-borrow` → Pod 全删、作业回到排队；
4. 冻结 dept-c → 新提交的 `g-low-3` 没有 Pod；此刻 dept-c 里在跑的作业不受影响；解冻后恢复。

**边界**：置顶只是"排序靠前"，不能突破 capability（配额是硬上限），也不能让 gang 凑不齐的作业起来。
所以演示里选的是"排在最前面抢一张空卡"，而不是"置顶就能插队进满配额队列"。

---

## H · 自定义 Volcano 插件（一个打分钩子真实生效）

**实现**（`scheduler-plugin/zoneaware/zoneaware.go`）
- `OnSessionOpen` 里 `ssn.AddNodeOrderFn("zoneaware", fn)`，对每个 `(task, node)` 打分：
  `zone` 命中 +60、`network.class` 命中 +40，都不命中给 50（中性，避免全塞一台），
  节点带 `volcano.sh/revocable-zone` 或 `revocable-node=true` 再 −50（分时借出的机器不适合长期任务）；
- 任务用 annotation 声明偏好：`scheduler.zoneaware.volcano.sh/preferred-zone` / `preferred-network`；
- 权重可用 `arguments: zoneaware.zoneWeight / networkWeight` 覆盖，默认 60/40。

**为什么必须重编译 scheduler**：Volcano 的插件表是 `pkg/scheduler/plugins/factory.go` 里编译期
`RegisterPluginBuilder` 注册的，且 volcano 依赖 `k8s.io/kubernetes` 的 staging 包（`v0.0.0`），
**不能作为独立 module 引入**。`build.sh` 的做法：clone 对应 tag → 注入插件 → 幂等 patch factory.go →
`go build ./cmd/scheduler` → 覆盖官方镜像的 `/vc-scheduler`。

**验证**
```bash
bash scripts/demo.sh h
kubectl get nodes -L topology.zone -L network.class
kubectl -n volcano-system logs deploy/volcano-scheduler | grep -c zoneaware     # > 0
kubectl -n gpu-pool get pods -l volcano.sh/job-name=data-prep -o wide          # 落在 az2
kubectl -n gpu-pool get pods -l volcano.sh/job-name=ft-0918 -o wide            # 落在 az1/rdma
```

**边界**：打分只影响"多个满足硬约束的节点之间的选择"。如果任务声明 `az2`，但 az2 节点卡不够或
predicates 不通过，插件也不会违背硬约束去塞——这正是要现场说明的"软约束 vs 硬约束"区别。

---

## I · TDM：白天推理优先 / 夜间训练优先

机制与完整回答见 `docs/04-kueue-and-tdm.md`，这里只给演示口径：

```bash
bash scripts/tdm.sh on      # 按当前钟点选一个在窗口内的 zone，打标签 + 起 4×2 卡的可撤销训练作业
bash scripts/tdm.sh close   # 把窗口改成"已过期"并重启调度器 → 观察 evict（约 1~2 分钟）
bash scripts/tdm.sh off     # 还原
```

**核心结论**（也是面试要问的"切换时运行实例如何处理"）：
1. 只有 `volcano.sh/preemptable: "true"` 的作业会被放到 revocable 节点，**线上不可中断业务根本不会落上去**；
2. 窗口关闭时 TDM 的 `victimsFn` **分批**驱逐（受 `tdm.evict.period` 节流、受 job budget 限制每次最多几个），
   不是整作业 kill；
3. 被驱逐的 Pod 由 VolcanoJob controller 重建 → 重新 enqueue → 窗口外拿不到原节点，只能等下个窗口或换节点；
4. 结果是"进度暂停 + 自动续跑"，代价是可预期的、可监控的。

---

## J · Kueue + Volcano 共存，准入与放置分离

**实现**：`deploy/kueue/`。Kueue 管准入（ClusterQueue 配额 8 卡），Pod 的 `schedulerName` 仍是 volcano，
并用 `scheduling.volcano.sh/group-name` + `group-min-member` 注解让 Volcano 建 PodGroup 做 gang。
Kueue **没有官方 VolcanoJob 集成**，所以用 `batch/v1` Job + `suspend: true` 走 Kueue 的标准路径。

**验证**
```bash
bash scripts/demo.sh j
kubectl -n gpu-pool get workloads                     # 8 卡作业：ADMITTED；16 卡作业：空/未准入
kubectl -n gpu-pool get job kueue-infer-4p -o jsonpath='{.spec.suspend}'   # 0 = 已放开
kubectl -n gpu-pool get pods -l job-name=kueue-overquota                   # 没有 Pod
```

**边界**：Kueue 准入 ≠ 能跑起来（Pod 可能因 Volcano gang 不满足而 Pending）；
Volcano 队列满 ≠ Kueue 会拒绝（Kueue 只看自己的 ClusterQueue 账）。这个错位就是 J 的考点，
详细回答见 `docs/04-kueue-and-tdm.md` 第 3 节。