# 03 · A~J 逐模块：实现、验证、边界

每段结构固定：**要求 → 实现 → 现场验证（要看到的输出）→ 边界/坑**。
命令默认在仓库根目录执行。

## 0. 环境声明（先看这一段，否则下面的命令会跑空）

本仓库有**两套运行环境**，下面的命令统一用 `$KC` 指 kubeconfig，**先选一套**：

```bash
# 环境一（默认）：面试/演示用的云主机 k3s，3 节点 × 8 张假卡
export KC=/etc/rancher/k3s/k3s.yaml            # 在服务器上执行
# 本机远程访问则用：export KC=~/gpu-live.kubeconfig  （见 docs/06 §1，需 tls-server-name）

# 环境二：自己用 make up 起的 kind 集群
export KC=.run/gpu-pool.kubeconfig             # scripts/up.sh 结束时导出的路径
```

之后所有 `kubectl` 都写成 `kubectl --kubeconfig "$KC" …`。两套环境的差异只有三处，其它命令通用：
节点名（k3s 是 `k3s-server/work01/work02`，kind 是 `gpu-pool-control-plane/gpu-pool-worker*`）、
假卡的投送方式（k3s 用 ConfigMap 分片 + initContainer，kind 用镜像）、调度器镜像（k3s 是官方
`vc-scheduler:v1.12.0`，kind 是自建 `…-zoneaware`）。

**各模块的验证程度不同，先看结论再看命令**（口径与 `docs/01` §2.2 证据矩阵一致）：

| 模块 | 程度 | 说明 |
| --- | --- | --- |
| A / B / C / D / E / F / G / J | ✅ 实机已验证 | 2026-12-13 在 k3s 集群跑通，记录见 `docs/06` |
| H | ⚪ 仅设计 | 自建调度器镜像没构建出来，实机是官方镜像、tiers 里没有 `zoneaware`（`09` §7） |
| I | ⚪ 仅设计 | TDM 时间窗与演示时刻冲突，未实机执行（`06` §5） |

所以 **H、I 两段的"期望输出"是按设计推的，不是实测记录**。照抄命令会看到 `plugin not found` 或没有
`zoneaware` 日志——那是预期内的失败，不是环境坏了。

---

## A · 带加速卡的可用环境（≥2 工作节点、任务真跑、卡数不漂移） 【✅ 实机】

**实现**
- kind 1 control-plane + 3 worker（`deploy/kind/cluster.yaml`），每台打 `topology.zone` / `network.class` /
  `node.kubernetes.io/instance-type=gpu-node-8x`；k3s 环境是 1 server + 2 agent，同一套标签手工打上。
- 加速卡由自研 device plugin 提供（`deploy/fake-gpu/`）：向 kubelet 注册 `nvidia.com/gpu`，
  `ListAndWatch` 返回 8 个 healthy device，`Allocate` 返回空设备（容器不需要真正的 /dev/nvidia*）。
- **明确否决 `kubectl --kubeconfig "$KC" patch node` 造假**：kubelet 每 10s 上报 `node.status`，patch 会在下一轮被覆盖，
  卡数"漂移"——这正是作业里"数量不漂移"要考的点。

**验证**
```bash
kubectl --kubeconfig "$KC" get nodes \
  -o custom-columns='NODE:.metadata.name,GPU:.status.allocatable.nvidia\.com/gpu,ZONE:.metadata.labels.topology\.zone'
# 期望：3 个节点各 8 卡，合计 24（k3s 环境里 k3s-server 也是 worker，见下）
kubectl --kubeconfig "$KC" -n kube-system get ds fake-gpu-plugin    # DESIRED 3 / READY 3
kubectl --kubeconfig "$KC" -n gpu-pool get pods -o wide | head      # 演示作业真实 Running
```

**关于"≥2 个工作节点"**：k3s 默认不给 server 打 `NoSchedule` taint，所以 `k3s-server` 同时也是可调度
worker，它那 8 张卡是真的能用的。因此实机上是 **3 个可调度节点 / 24 卡**，其中 `work01`、`work02`
两台纯 worker 已满足原型"≥2 个工作节点"的要求，server 的 8 卡算额外收益。这个选择有个直接后果：
`Σcapability = 22` 的基数包含了 server 的卡，所以任何"把 server 排除在卡池外"的口径都会让配额账对不上。
想复现"2 worker / 16 卡"的话，给 server 打 taint 并把 `Σcapability` 降到 14 以内。

**边界**：device plugin 只声明资源、不提供设备文件，所以容器里 `nvidia-smi` 会失败——这一点在文档里写清楚，
不伪装成真卡。换真卡时只要把 DaemonSet 换成 NVIDIA 官方 plugin，其余清单不用改。

---

## B · 证明业务负载由 Volcano 调度 【✅ 实机】

**实现**：所有演示作业都是 `batch/v1 Job`，Pod 模板写 `spec.schedulerName: volcano`（vcjob 不采集，
作业对象走 Kueue in-tree 的 batch Job 路径）；每个作业由**预建** `PodGroup` 承载 gang 语义，默认调度器没有这个对象。

**验证（三条独立证据）**
```bash
kubectl --kubeconfig "$KC" -n gpu-pool get pods -o custom-columns=NAME:.metadata.name,SCHEDULER:.spec.schedulerName,NODE:.spec.nodeName
# 期望：SCHEDULER 列全是 volcano
kubectl --kubeconfig "$KC" -n gpu-pool get podgroup                 # 每个 job 一个 PG，PHASE=Running/Inqueue
kubectl --kubeconfig "$KC" -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep -E 'ft-0918|zoneaware'
# 期望：allocation 日志 + zoneaware 的 placement 日志
```

**对照实验**（现场可做，默认不污染环境）：把某个 Job 的 `schedulerName` 改成 `default-scheduler` 提交，
它会没有 PodGroup、也不会被 gang 约束——反证业务确实依赖 Volcano 的能力。

---

## C · 4 个队列、配额 8/4/6/4、超额只排队 【✅ 实机】

**实现**：配额的真身在 Kueue（`deploy/kueue/10-resource-flavor-and-cq.yaml` 的 `nominalQuota` 8/4/6/4，
带 cohort `gpu-cohort`；Σ=22，集群 24 卡，留 2 卡应急余量，不超卖），Volcano `deploy/queues.yaml`
只留 `weight` / `reclaimable`（不写 `capability`），落地不设额度闸门
（`reclaimable: true` + `weight: 1`，没有第二层保底）。基线负载让 dept-a 用满 8 卡，再提交一个 8 卡新作业。

**验证**
```bash
bash scripts/demo.sh c
kubectl --kubeconfig "$KC" get clusterqueue cq-dept-a          # nominalQuota 8，flavorsReservation 8
kubectl --kubeconfig "$KC" -n gpu-pool get workloads            # 新作业停在 WaitingForQuota / PENDING
kubectl --kubeconfig "$KC" -n gpu-pool get job train-multimodal -o jsonpath='{.spec.suspend}'   # true：Pod 没被创建
```

**边界**：`nominalQuota` 不是"预留"，cohort 里别人空着时本队列可以**借**到配额以上（D 段，
`borrowWithinCohort=LowerPriority`）；真正拦住新作业的是"Kueue 拿不到配额"或"Volcano 凑不齐 gang"，
两者在控制台里是不同原因（`quota` vs `gang` / `admitted`）。

---

## D · 借用与回收的完整往返 【🟢 借用、回收均已实机】

> 本节记录的是**改造前**（配额住在 Volcano `capability` 上）的实机往返，事实仍成立。
> 改为「Kueue 管准入」之后，借用的**裁决权**移到了 cohort（`borrowWithinCohort=LowerPriority`），
> 回收走 `reclaimWithinCohort=Any`（份额一要就收）；**第四版已删掉 `borrowingLimit`**，
> 借入以集群上限为准（早期"借入封顶在配额"的结论已不适用，
> 组合的实测见 `docs/04` §5.1）；`deploy/demo/06/07` 已转成 `PodGroup + batch Job`。
>
> **cohort 口径下的回收已补实机证据（2026-12-16 21:58）**：dept-c 提交 4 卡 `ct1` 后，
> 借用方 `bt1`（dept-b，8 卡）被整组驱逐，`ct1` 随即准入并落到 `gpu-node-03`，
> 事件里写明"回收 8 张卡 / 占用 4 张卡"。同一轮还查出 `Any` 曾被控制台改配额降级成
> `LowerPriority`，修复与验证见 `docs/10`。

**实现**（`deploy/demo/06-d-borrow-base.yaml` → `07-reclaim.yaml`）
1. 铺满 24 卡：`d-a-train` 8（dept-a 满）+ `d-b-gang` 4（dept-b 满）+ `d-c-base` 2 + `d-c-borrow` 4（dept-c = 6，
   超出自己配额的部分是从 dept-d 的空位借的）+ `d-platform` 6（挂 dept-a，超出配额的 6 张从 cohort 借）；
2. `d-reclaim` 3 卡（`gpu-urgent`，100000）进 dept-d，此刻 dept-d allocated=0 且集群 0 空闲 → **starving job**
   触发 `reclaim`/`preempt`，在 `reclaimable: true` 的队列里挑优先级最低的 Pod 收卡。

**注意**：没有 guarantee 之后，reclaim 的受害者不是"只从某个固定队列收"。实测这一轮被驱逐的
是 `d-a-train-worker-0`（dept-a 的 8 卡整 Pod）、`d-c-borrow-worker-3`（dept-c）、`d-platform-worker-1`（default）——
因为它们的 `priorityClassName` 都是 `gpu-normal`，Volcano 在可回收队列里按优先级平票选择。
`d-a-train` 要求 8 卡连续，被抢走 1 张后只能整体回到 Pending；dept-c 从 6 掉到 5、default 从 6 掉到 5、
dept-d 从 0 升到 3，`d-reclaim` 三个 Pod 全部 Running 之后回收动作才停。

**验证**
```bash
bash scripts/demo.sh d
kubectl --kubeconfig "$KC" get queue                       # 回收前 dept-a 8 / dept-c 6 / default 6 / dept-d 0
                                                           # 回收后 dept-d 3，被收的队列各降一些
kubectl --kubeconfig "$KC" -n gpu-pool get pods -l volcano.sh/job-name=d-c-borrow
# 期望：部分 Pod 被删（Terminating），d-reclaim 起来
```
控制台事件时间线会同时出现三类记录：被回收队列的 Pod 被驱逐、dept-d 从 Pending→Running、队列 allocated 变化。

**边界**：具体回收几个 Pod、从哪个队列收，取决于 Volcano 当轮的 victim 选择与各 job 的 `minAvailable`/优先级，
所以脚本打印**实际值**而不是断言固定数字；文档只承诺方向性结论——**dept-d 从 0 往上走、集群里有人往下走**。
要让"只收某一个队列"成立，得给它配更低的 PriorityClass，而不是靠 guarantee。

---

## E · gang：minMember=4，只剩 2 卡时全 Pending 【✅ 实机】

**实现**：`09-fill-22.yaml` 把集群填到 22/24（空闲 2 卡），再提交 4 Pod × 1 卡、`minAvailable: 4` 的
`ocr-batch-01`。gang 插件在 job 级判定：凑不齐 4 个 Pod 的落点，一个都不绑。

**验证**
```bash
bash scripts/demo.sh e
kubectl --kubeconfig "$KC" -n gpu-pool get pods -l volcano.sh/job-name=ocr-batch-01   # 0/4 Running，全部 Pending
kubectl --kubeconfig "$KC" -n gpu-pool get podgroup ocr-batch-01 -o jsonpath='{.status.conditions}'  # Unschedulable
# 对照实验：把 minAvailable 改成 2，立刻起 2 个 Pod
kubectl --kubeconfig "$KC" -n gpu-pool patch vcjob ocr-batch-01 --type=merge -p '{"spec":{"minAvailable":2}}'
```

**边界**：gang 只保证"要么全起、要么都不起"，不保证"卡在物理上连续"。连续卡是 NUMA/拓扑感知调度的事，
不在本作业范围（原型事件里写的"资源连续"是错误表述，见 docs/02 第 3 节）。

---

## F · 四类排队原因的区分（控制台共 8 类，见 01 §5） 【✅ 实机】

**实现**：`backend/reason.go` 的判定顺序（8 类，完整表见 `01` §5）=
`orphan` → `suspend` → `已调度` → `队列冻结` → `亲和性` → `gang` → `配额` → `资源等待`。
每类都带 `evidence`（`queue.status`、`podgroup.conditions`、逐节点空闲卡列表），前端弹窗直接展示，
点击可复制对应 `kubectl` 命令。**注意两处已知限制**：归因本身不读 PodGroup conditions（只展示）；
亲和性只判 `nodeSelector`（`nodeAffinity`/taints 未解析）。

**验证**
```bash
bash scripts/demo.sh f
kubectl --kubeconfig "$KC" -n gpu-pool get podgroup
curl -s localhost:8080/api/jobs | grep -o '"name":"[^"]*"\|"reasonCode":"[^"]*"'
```
期望四类同时出现：

| 作业 | 原因 | 决定性的证据 |
|---|---|---|
| `train-multimodal` | 配额不足 | dept-a `allocated` 8 = `nominalQuota` 8（早期口径写作 `capability`，该字段已不再使用） |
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

## G · 置顶 / 驱逐 / 冻结三项手动干预 【✅ 实机】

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

**边界（两件事要分开讲）**：

1. 置顶**不突破队列配额**。配额是硬上限，队列额度用满时，置顶的作业照样排队——这一点不变。
2. 但置顶改变的不只是"排序"，还有**抢占资格**：改完 `Workload.spec.priority`（+ `PodGroup.spec.priorityClassName`）之后，
   Volcano 的 `preempt` action 会在下一个 session 里挑低优先级作业驱逐。实机上就发生过一次——
   置顶 `ocr-batch-01` 后，6 卡的 `train-llm-01` 被真的赶走（`docs/06` §3 G 行）。

所以演示有两种，**不是二选一**：弱版本是"抢一张刚空出来的卡"，强版本是"抢占低优作业"。实机拿到的是
强版本，`03` 早期只写了弱版本并把机制说窄了，现已按实测校正。

---

## H · 自定义 Volcano 插件（一个打分钩子真实生效） 【✅ 真集群已验证 · 2026-12-16】

> 线上镜像是自研的 `172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware2`，
> configmap 里以 `zoneWeight=100 / networkWeight=100` 加载（解析生效的证据：每轮 session 一行
> `zoneaware: session open, zoneWeight=100.0 networkWeight=100.0`）。
> 验证脚本：`scheduler-plugin/zoneaware/test-h.sh`（四用例，含「偏好不存在的区仍能调度」这一否定用例）。

**实现**（`scheduler-plugin/zoneaware/zoneaware.go`）
- `OnSessionOpen` 里 `ssn.AddNodeOrderFn("zoneaware", fn)`，对每个 `(task, node)` 打分：
  `zone` 命中 +70、`network.class` 命中 +30（默认 60/40，线上覆盖为 70/30），都不命中给 50（中性，避免全塞一台），
  节点带 `volcano.sh/revocable-zone` 或 `revocable-node=true` 再 −50（分时借出的机器不适合长期任务）；
- **它是纯打分，不过滤**：偏好不命中只是拿 0 分，Pod 照样能落在别的区；
- 任务用 annotation 声明偏好：`scheduler.zoneaware.volcano.sh/preferred-zone` / `preferred-network`。

**为什么必须重编译 scheduler**：Volcano 的插件表是 `pkg/scheduler/plugins/factory.go` 里编译期
`RegisterPluginBuilder` 注册的，且 volcano 依赖 `k8s.io/kubernetes` 的 staging 包（`v0.0.0`），
**不能作为独立 module 引入**。`build.sh` 的做法：clone 对应 tag → 注入插件 → 幂等 patch factory.go →
`go build ./cmd/scheduler` → 覆盖官方镜像的 `/vc-scheduler`。

**验证（2026-12-16，三节点集群 `gpu-node-01/02=az1·rdma`、`gpu-node-03=az2·tcp`）**
```bash
REG=172.31.11.166:5000 bash scheduler-plugin/zoneaware/test-h.sh
```
实测结果：

| 用例 | 期望 | 实测 |
|---|---|---|
| `h-soft-az2` 偏好 az2 | 落 `gpu-node-03` | ✅ `gpu-node-03` |
| `h-soft-az9` 偏好不存在的 az9 | **照样调度成功**（证明只打分不过滤） | ✅ `gpu-node-02` |
| `h-soft-rdma` 偏好 rdma | 落 rdma 节点 | ✅ `gpu-node-01` |
| `h-hard-az2` `nodeSelector` 锁 az2 | 落 `gpu-node-03` | ✅ `gpu-node-03` |

每次放置都有一行日志打点（`zoneaware.go:109`）：
`zoneaware: task gpu-pool/h-soft-az2 placed on node gpu-node-03`。

**边界**：打分只影响"多个满足 predicates 的节点之间的选择"。偏好不存在（如声明 `az9`）不会失败，
只是所有节点都拿不到加分，最终按默认策略落一个——这正是"软偏好"的含义。
`h-hard-az2` 那条用例是用手写 YAML 的 `nodeSelector` 做的对照组，验证「硬约束确实能锁区」。

**控制台侧的硬亲和（2026-12-16 晚加回）**：提交表单现在有两栏，一软一硬，正好拿来做对照：

| 表单字段 | 落到 Pod 上是什么 | 语义 |
|---|---|---|
| 网络偏好（软） | 注解 `scheduler.zoneaware.volcano.sh/preferred-network` | 只打分；rdma 没卡时照样落到 tcp 节点跑起来 |
| 区域硬亲和（硬） | `affinity.nodeAffinity.required...nodeSelectorTerms[].matchExpressions`（`topology.zone In [值]`） | 过滤；该区没卡就整组排队，绝不降级到别的区 |

实测（真集群，`az-hard1` 硬亲和 az1 / `az-hard2` 硬亲和 az2，各 1 Pod × 1 卡）：
两个 Pod 分别落在 `gpu-node-01`（az1）与 `gpu-node-03`（az2），Pod 上的
`nodeAffinity` 与提交值一致；提交 `az9` 直接 400 并列出可选可用区。

---

## I · TDM：白天推理优先 / 夜间训练优先 【✅ 实机（2026-12-16）】

> **已实测**：`scheduler-plugin/tdm/test-tdm.sh` 在真集群跑通 A→B→C 三段（窗口内落 revocable 节点 →
> 越窗被驱逐并回 Pending → 窗口重开自动恢复），事件原文见 `docs/04` §3.1。
> 早期"仅设计"的标注作废；实测中踩到的三个静默失效坑见 `docs/10` 第 13 条。
>
> **2026-12-17 更新**：越窗驱逐已从 Volcano 的 `shuffle` action 改为控制台 `backend/tidewatch.go`
> 每 10 秒自行执行（shuffle 在 v1.12.0 上会撞 `Resource.Sub` panic）。见 `docs/04` §5.1。

机制与完整回答见 `docs/04-kueue-and-tdm.md`，这里只给演示口径：

```bash
bash scheduler-plugin/tdm/test-tdm.sh   # 自包含 A→B→C，窗口按当前 CST ±5 分钟自动算，trap 自动还原
```

**核心结论**（也是面试要问的"切换时运行实例如何处理"）：
1. 只有带 `volcano.sh/preemptable: "true"` 的作业会被放到 revocable 节点，**线上不可中断业务根本不会落上去**；
2. 窗口关闭时由控制台 `tidewatch` **分批**驱逐（10 秒一轮、每轮最多 2 个、每作业 1 个），
   不是整作业 kill；删完写一条 `tdm-evict` 审计，页面上能对账；
3. 被驱逐的 Pod 由 **batch Job controller** 重建 → 重新入队 → 窗口外拿不到原节点，只能等下个窗口或换节点；
   **每次驱逐都消耗 `backoffLimit`**（`podFailurePolicy` 对这条路径无效，见 `docs/10` 第 15 条）；
4. 结果是"进度暂停 + 自动续跑"；本项目选的是**不自动驱逐**路线（`preemptable: "false"` 跑完为止），
   代价是可预期的、可监控的。

---

## J · Kueue + Volcano 共存，准入与放置分离 【✅ 实机】

**实现**：`deploy/kueue/`。Kueue 管准入（ClusterQueue 配额 8 卡），Pod 的 `schedulerName` 仍是 volcano；
`PodGroup` 由**控制台/清单预先创建**并写 `ownerReferences` 指向宿主 Job（不是"让 Volcano 从 Pod 注解反建"），
Pod 模板同时带 `scheduling.volcano.sh/group-name` 标签供 gang 插件归组。
Kueue **没有官方 VolcanoJob 集成**，所以用 `batch/v1` Job + `suspend: true` 走 Kueue 的标准路径。

**验证**
```bash
bash scripts/demo.sh j
kubectl --kubeconfig "$KC" -n gpu-pool get workloads                     # 8 卡作业：ADMITTED；16 卡作业：空/未准入
kubectl --kubeconfig "$KC" -n gpu-pool get job kueue-infer-4p -o jsonpath='{.spec.suspend}'   # 0 = 已放开
kubectl --kubeconfig "$KC" -n gpu-pool get pods -l job-name=kueue-overquota                   # 没有 Pod
```

**边界**：Kueue 准入 ≠ 能跑起来（Pod 可能因 Volcano gang 不满足而 Pending）；
Volcano 队列满 ≠ Kueue 会拒绝（Kueue 只看自己的 ClusterQueue 账）。这个错位就是 J 的考点，
详细回答见 `docs/04-kueue-and-tdm.md` 第 3 节。
