# 01 · 架构与资源账本

> 本文档按 **2026-12-16 的实际集群环境**（k3s 云主机 + 已部署 console）复核过一遍：拓扑、版本基线、
> 数据源、原因分类器顺序、写操作清单都以代码与实机为准。部署过程见 `08`，踩坑见 `09`。
>
> 2026-12-16 复核修正：节点名与网络标签改按现场（`gpu-node-01/02/03`）；调度器镜像改为自建
> `v1.12.0-zoneaware2` 且 tiers 内含 `zoneaware`；`borrowingLimit` 相关的"借入硬顶"叙述全部作废
> （第四版决策已删该字段，以集群上限为准）；任务主体只剩 `batch/v1 Job`（vcjob 采集已删）；
> TDM 已有实机证据；dept-c 配额按现场确认为 6（原稿写 8，Σ=22 而非 24）；原因分类器实际 12 个 code。

## 1. 目标与边界

做的是**一个能对账的控制台**，不是又一个示意图：

- 界面上每个数字都能在集群里找到出处（`kubectl` 一条命令就能对上）；
- 原型里有、而真实系统里不存在的字段，要么用可解释的推导替代并标注，要么明确砍掉（见 `02-prototype-gaps.md`）；
- 手动干预（置顶 / 驱逐 / 冻结解冻 / 新建队列 / 改配额 / 提交作业）必须写真实 API，刷新后状态要能自证。

边界（作业明确不要求的）：不做登录/多租户审批流、不做像素级还原、不自己实现调度器（用 Volcano）。

## 2. 部署拓扑（按实机环境写，不是按 design 理想态）

线上跑的就是这一套：**一台云主机上既有 k3s 集群、又有控制台**。控制台不是 mock，它每 2 秒读一次
这个 apiserver，页面上每一个数字都能在集群里 `kubectl` 到。

```
        公网 http://180.184.175.138:8080/
                    │
   ┌────────────────┴───────────────────────────── 云主机 k3s-server（2C/8G, Ubuntu 22.04）──┐
   │                                                                                      │
   │  gpu-console（systemd: gpu-console.service，-addr 0.0.0.0:8080）                      │
   │   └─ /etc/gpu-console/kubeconfig（k3s admin，600）                                     │
   │                                                                                      │
   │  k3s v1.37.3+k3s1 / containerd 2.3.7，1 server + 2 agent                              │
   │   ├─ gpu-node-01 topology.zone=az1  network.class=rdma   nvidia.com/gpu: 8（含 control-plane）│
   │   ├─ gpu-node-02 topology.zone=az1  network.class=rdma   nvidia.com/gpu: 8            │
   │   └─ gpu-node-03 topology.zone=az2  network.class=tcp    nvidia.com/gpu: 8            │
   │                                                                                      │
   │  命名空间：                                                                            │
   │   ├─ kube-system   fake-gpu-plugin (DaemonSet 3/3，注册 24 张假 nvidia.com/gpu)         │
   │   ├─ volcano-system volcano-scheduler v1.12.0（自建镜像 -zoneaware2）/ controllers     │
   │   │                / admission                                                       │
   │   ├─ kueue-system   kueue-controller-manager v0.21.1（helm release）                   │
   │   └─ gpu-pool       业务作业 + 4 个部门 Queue                                          │
   └──────────────────────────────────────────────────────────────────────────────────────┘
```

和「理想设计」的三处事实差异，文档与汇报都按实况说：

| 项 | 设计里写的 | 实机是 | 影响 |
|---|---|---|---|
| 调度器镜像 | 自建 `volcano-scheduler:v1.12.0-zoneaware` | 自建 `172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware2`，tiers 里**有** `zoneaware`（zoneWeight 100 / networkWeight 100） | 模块 H 走自建镜像，见 `03` H 章、`08` §5、`09` §7 |
| 集群搭建 | `make up`（docker + kind 现场造） | 服务器上没有 docker/go/git，且有既有 k3s → 只部署控制台本体 | 集群侧一行没动，`08` §3 有取舍理由 |
| 控制台位置 | 宿主机跑 `:8080` | systemd 托管在服务器上，公网 `:8080` | 无鉴权写接口直接暴露，见 `09` §9 |

**为什么控制台是一个独立进程，而不是 Operator / CRD / 塞进集群里**：这件作业要回答的问题是
"现在到底发生了什么事，凭什么"，它必须是**零侵入的观察者**——不改集群任何对象就能把现状讲清楚。
做成 Operator 就意味着要往集群里装东西，评审时反而说不清"你看到的数字是你的 Operator 生成的，
还是集群本来就这样"。代价也很清楚：控制台需要一份 kubeconfig（实机上给的是 admin 权限，所以必须自己
补鉴权，见 `09` §9），并且它的可用性依赖外部网络。

——所有"为什么不选另一条路"的取舍汇总在 §11。

### 2.1 版本基线（这张表比任何截图都重要）

| 组件 | 实际版本 | 关键细节 |
|---|---|---|
| K8s | k3s `v1.37.3+k3s1` | containerd 2.3.7；kubeconfig 内地址是 `127.0.0.1:6443`，证书 SAN 不含公网 IP |
| 调度器 | Volcano `v1.12.0` | `kubectl apply` 官方 install 清单（非 helm release） |
| 准入层 | Kueue `v0.21.1` | CRD **只 served `v1beta2`**，写 `v1beta1` 会 List 失败 |
| 加速卡 | 24 张假卡 | 无 Docker 构建镜像 → 二进制切 11 片塞 ConfigMap，initContainer 拼接后拉起 |
| 优先级类 | `gpu-urgent/high/normal/low` | 100000 / 1000 / 500 / 100，PodGroup 与 Pod 都吃 |
| 队列 | `dept-a/b/c/d`（+ Volcano 自带的 `root` / `default`，控制台不展示） | **配额只有一处**：Kueue `ClusterQueue.nominalQuota`（gpu 8/4/6/4，Σ=22，集群 24 卡，**留 2 卡应急余量**）；Volcano `Queue` 只留 `weight` / `reclaimable`，不写 `capability`（它不理解 cohort 借用，会挡死已准入作业） |

控制台对版本差异的处理是从代码里做**能力探测**，而不是写死：Workload 按 `v1beta2 → v1beta1` 依次
尝试，`/api/meta` 会把实际命中的 `workloadApiVersion` 回给前端；队列状态读 `status.state`
（v1.12 起 `spec.state` 已从 CRD 移除）。

### 2.2 证据矩阵（唯一事实来源，其它文档一律引这张表）

写"已验证"必须有落点。下表的判定口径只有三档：`✅ 实机` / `🟡 仅本地自测` / `⚪ 仅设计`。

| 模块 | 内容 | 程度 | 证据 |
| --- | --- | --- | --- |
| A | 环境与卡数（3 节点 × 8 = 24 张假卡） | ✅ 实机 | `docs/06` §2；`evidence/live-overview.json` |
| B | 调度器为 Volcano、任务真跑 | ✅ 实机 | `docs/06` §2、`evidence/live-after-fix.json`（`scheduler.version`） |
| C | 4 队列配额 8/4/6/4（Σ=22 < 集群 24 卡，留 2 卡余量），准入由 Kueue `nominalQuota` 把关 | ✅ 实机 | `docs/06` §3；`kubectl get clusterqueue cq-dept-c -o yaml` |
| D | 借出 → 回收往返（cohort + `reclaimWithinCohort=Any`，**不设 `borrowingLimit`**，借入以集群上限为准） | ✅ 实机（dept-b 借入 4 卡、dept-a 释放后被回收，见 `docs/04` §5.1 第四版结论） | `docs/06` §3 |
| E | gang 调度 | ✅ 实机 | `docs/06` §3（22/24 后提 4 Pod → `gang`） |
| F | 亲和性 / 冻结 | ✅ 实机（仅 `nodeSelector` 路径） | `docs/06` §3 |
| G | 置顶 / 驱逐 / 冻结三项手动干预 | ✅ 实机（含一次真实抢占） | `docs/06` §3、§4 |
| H | `zoneaware` 自定义插件打分 | ✅ 实机（2026-12-16 四用例） | `docs/03` H 章节、`09` §7 |
| I | TDM 时间窗内借出 / 越窗驱逐 / 窗口重开恢复 | ✅ 实机（2026-12-16 单区 A→B→C 全绿） | `docs/04` §3.1 实测事件原文、`scheduler-plugin/tdm/test-tdm.sh` |
| J | Kueue 准入（admitted / suspend） | ✅ 实机 | `evidence/live-after-fix.json`（`/api/workloads`） |
| 控制台全链路 | 接口语义、事件链、写操作 | 🟡 本地自测 + ✅ 实机复测 | `localtest_test.go`、`docs/07` §4 |

## 3. 数据流

```
k8s API ──(每 2s)──► kube.go: snapshot()
                      ├─ nodes           : allocatable/used 卡数、labels（zone/net/revocable）
                      ├─ pods            : schedulerName、nodeName、GPU request、owner
                      ├─ kueue ClusterQueue: 队列本体 = 配额(nominalQuota)/已用(flavorsUsage)/借入(borrowed)/冻结(stopPolicy)
                      ├─ volcano Queue   : 影子对象，只取 spec(weight/reclaimable) 两个调度层参数
                      ├─ batch/v1 Job    : **唯一的任务主体**（Kueue 准入的那类作业，suspend → Pending）
                      │                    vcjob 不采集：集群里即便残留 VolcanoJob 也不进任务列表
                      ├─ PodGroup        : minMember、phase、conditions，按 ownerReferences 归并到宿主 Job
                      ├─ kueue Workload  : status.admission（clusterQueue / podSetAssignments → 已分配卡数）
                      └─ scheduler Pods  : 调度器存活 + 镜像 tag 反推版本
                              │
                              ├─► reason.go: explain(job)   → 12 个原因码 + 证据（见 §5）
                              ├─► events.go: diff(prev,cur) → 变化事件（倒序，环形缓冲 400 条）
                              ├─► audit.go: 写接口记操作（环形缓冲 500 条 + JSON Lines 落盘）→ /api/audit
                              ├─► api.go: 视图模型（queue/job/node/workload 四层）→ JSON
                              └─► webapi.go: 原型字段形状（kpi/queues/jobs/nodes/events/warnings）→ JSON
                                                             │
                  原型 index.html（结构原样）◄─────────────────┘ 3s 轮询 /api/web
                        └─ 自带 <script src="/live.js"> → live.js 覆盖 NODES/QUEUES/JOBS/EVENTS
                                                          → 调原型 render* 重画（见 §9）
                                                          并在侧栏 append「操作记录」入口 → /audit.html
```

**任务的身份以「宿主 Job」为准**，这是实机踩过坑之后定下来的规则：

- **任务主体只有 `batch/v1 Job`**（Kueue 准入类作业）；VolcanoJob 的采集已整段删除，集群里即便残留
  也不会出现在任务列表里。PodGroup 只提供 gang 信息与优先级，**不单独成条目**；
- PodGroup 找宿主看 `ownerReferences(kind=Job)`；Pod 找宿主依次看 `volcano.sh/job-name` →
  `job-name` → `ownerReferences`。Kueue 的 Pod 只带 `job-name`，少走这一路就会出现
  「Pod 在跑、任务 0 卡」；
- 副本数、单 Pod 卡数、绑定节点、运行/排队 Pod 数**一律从 Pod 实算**，不从 `minMember` 反推。

**为什么是"宿主 Job 优先"而不是"PodGroup 优先"**：PodGroup 是调度器内部对象，它的 `minMember`
是**调度要求**，不是**副本数**；它也没有"每 Pod 几张卡""绑在哪个节点"这些字段，用它当任务主体只能靠
猜。反过来，Pod 是既成事实：有 Pod 就一定能反算出副本、卡数、节点、运行/排队数量。用一个类比——
PodGroup 是施工许可证，Pod 是已经盖起来的楼，报数当然要数楼。

同理，**为什么数字必须从 Pod 实算而不是读 spec**：`spec` 是"想要多少"，`status` 与 Pod 是"实际成了多少"。
作业里最容易出现的错就是拿 spec 显示 completed 的作业，评审一对照就露馅。

**为什么用轮询而不是 watch/informer**：控制台是只读展示 + 低频写操作，2 秒全量快照的复杂度与一致性
成本都低于维护一堆 informer；实机规模（3 节点、几十个 Pod）这份开销可以忽略。更实际的一点是：
**轮询拿到的一定是完整快照**，不会出现 informer 缓存落后于 apiserver、页面上某个字段还是十秒前的旧值
却没有任何提示的情况——而这个控制台的全部价值就是"数是对的"。集群规模上千时需要改成 informer +
增量聚合，这是明确的演进点，不是现在的负债。

**写操作不等下一次 tick**：提交任务 / 冻结解冻 / 置顶 / 驱逐 / 改配额 / 新建队列，接口在返回 200 之前
（提交是同步，其余是投一个 `kick` 信号）让后台立刻重扫一次。否则最坏要等"2 秒快照 + 3 秒页面轮询"
才在页面上看见结果——实测提交后要 5 秒才出现，用户会以为页面没刷新、直接手动 reload。前端配合做两件事：
提交成功后立刻 `refresh()` 并按名字高亮新行 10 秒（行是整体重画的，所以高亮在每次渲染后重贴），
以及一个 700ms × 4 次的短补刷兜底；如果当前筛选恰好把新任务挡住（队列/状态/关键字），只清掉会挡住
它的那个条件。

## 4. 资源账本：两层配额，一张表说清

**先钉死一个结论：队列管的是准入，准入由 Kueue 做，Volcano 只负责把 Pod 落到卡上。** 早期版本拿
Volcano `Queue.capability` 当配额闸门，实测证伪：dept-a 8/8 占满后提交 2 卡作业仍然被调度——
capability 在 proportion 插件里只影响份额与回收资格，**不构成准入拦截**，所谓"排队"其实是 Pod 先创建、
再靠 gang 卡住，属于伪排队。改成 Kueue 之后，"能不能进"与"落到哪"才是两件事：

| 层 | 组件 | 对象 | 决定什么 | 现场怎么验证 |
|---|---|---|---|---|
| 准入 | Kueue | `ClusterQueue.nominalQuota` + `LocalQueue` + Workload | 这个作业**能不能进**：拿不到 `QuotaReserved` 时 `Job.spec.suspend=true`，**一张 Pod 都不会创建** | `kubectl -n gpu-pool get workloads`（`RESERVED IN` / `WaitingForQuota`） |
| 落地 | Volcano | `PodGroup`（`minMember`、queue、优先级） | 这批 Pod **能不能同时放下**、放哪几张卡、谁该被回收 | `kubectl -n gpu-pool get podgroup`（`Inqueue` / `Running` / `Unschedulable`） |

于是"配额"只有一个数（`nominalQuota`），而且**只写在 Kueue 里**。Volcano `Queue` 上不再写 `capability`：
它的队列额度检查不认识 Kueue 的 cohort 借用，会变成一道比准入更早的闸门。实测过这一幕——`dept-a`
`nominalQuota=8`，Kueue 借 4 张放行了一个 4 卡作业（Workload `ADMITTED True`、Job resumed、Pod 已创建），
但 `dept-a` 的 Volcano `capability=8` 已被两个 4 卡作业占满，Volcano 判 `NotEnoughResources`，PodGroup 永久
`Inqueue`：**作业准入成功、永远不跑**。所以在 `deploy/queues.yaml` 里只保留 `weight` / `reclaimable`。
控制台新建队列、改配额也只在 Kueue 侧写入（改配额时顺手把历史遗留的 `capability` / `guarantee` 抹掉）。

作业对象也随之换了：Kueue in-tree 集成里**没有 vcjob**（支持 Batch Job / JobSet / MPIJob / RayJob /
Pod & PodGroup / LWS），所以队列化的作业是 `batch/v1 Job(spec.suspend=true)` + 一个 `PodGroup`，
Job 上打 `kueue.x-k8s.io/queue-name=lq-<queue>`；Pod 模板同时带标签 `scheduling.volcano.sh/group-name=<job>`
（gang 插件读的）与注解 `scheduling.k8s.io/group-name=<job>`（Kueue / podgroup-controller 归组读的），
PodGroup 写 `minMember` + `minResources`（整组 GPU 数 = minMember × 单 Pod 卡数）。五件套的最小可跑样例见 `docs/04` §4.1。

**一个必须踩过才知道的细节**：ClusterQueue 的 `coveredResources` **只写 `nvidia.com/gpu` 不够**，
Workload 会报 `couldn't assign flavors to pod set main: resource memory unavailable in ClusterQueue`，
作业永远进不来。所以 `cq-dept-*` 同时覆盖 gpu / cpu / memory（cpu=配额×4，memory=配额×16Gi）。

**PodGroup 的 `ownerReferences` 必须指向 Job 的 uid**：写错成 PodGroup 自己的 uid，垃圾回收器会认为
宿主已消失，一秒内把刚建好的 PodGroup 删掉——现场表现是"作业准入成功、Pod 也创建了，但集群里查不到
PodGroup，Pod 全部 Pending 且 `Events: <none>`"。这条是本轮改造里最后一个被定位的坑。

Volcano 侧字段的语义（字段名与 `v1beta1.Queue.Status` 对齐）：

| 字段 | 来源 | 含义 | 常见误解 |
|---|---|---|---|
| `capability` | Queue.spec | **不再使用**：本项目不往 Volcano 队列写这个字段（只留 `weight` / `reclaimable`） | 以为它可以当第二道额度闸门——它只认本队列已分配，不理解 Kueue 的借用，会把已准入作业挡死 |
| `deserved` | **Queue.spec**（proportion 插件回写） | 当前应得份额：按 weight 与空闲情况算出的参考值 | 以为在 `status` 里；或以为是自己填的 |
| `allocated` | Queue.status | 当前实际占用（所有已绑定 Pod 的 GPU 之和） | 以为等于 Running 的 Pod 数×卡数（含 Pending 已预留的情况） |
| `reclaimable` | Queue.spec | 超出 deserved 的部分是否允许被 `reclaim` **这个 action** 拿回去 | 以为它能阻止 `preempt`（抢占是另一套 action，不看它） |
| `weight` | Queue.spec | 集群有空闲时按权重分配剩余份额 | 以为它能压制 capability |

**本项目只用一个数字表达"配额"：Kueue 的 `nominalQuota`（页面上的"配额"列就是它）。** Volcano 允许再设一层
`spec.guarantee`（保底份额，reclaim 不会把队列压到它以下），但我们不用。理由是保底会和借用叠成两套账：页面要同时解释"配额内 / 保底 / 借来的"三层，
运维改一个数字还要判断另一个数字的约束，而它带来的收益（队列被回收时的下限）可以用更简单的办法拿到——
`ΣnominalQuota ≤ 集群总卡数` 保证不超卖（本项目 8/4/6/4 = 22/24，留 2 卡应急余量），
`reclaimable: true` 保证已发出去的卡在 Volcano 侧收得回来，cohort 侧则靠
`reclaimWithinCohort=Any`（份额一要就回）。**第四版决策已删掉 `borrowingLimit`**：借入以集群上限为准，
见 `docs/04` §5.1。少一层预算，也少一类"配额 4 保底 2 到底能跑几个"的追问。

**`deserved` 的位置是这张表唯一的反直觉点**：v1.12 的 proportion 插件把结果写回 **`spec.deserved`**（不是
status），而且**只回写 `root`**，叶子队列（`dept-a`…）的 `spec.deserved` 常年为空。所以代码是
`spec.deserved` 优先、`status.deserved` 兜底；两者都读不到就显示 0，**不再拿别的字段兜底**——
早前用 `guarantee` 填这个空，结果把"配额内的正常占用"算成了"借用"。
现场核对：`kubectl get queue dept-a -o yaml | grep -A3 deserved` 在叶子队列上大概率看不到值——这不是 bug。

本项目的具体配置（集群 24 卡）：

| 队列 | 配额（= Kueue `nominalQuota`） | 说明 |
|---|---|---|
| dept-a 大模型应用部 | 8 | 训练主力 |
| dept-b 智能计算平台部 | 4 | gang 型任务（feature 流水线） |
| dept-c 视觉检索部 | 6 | OCR/检索，经常借用 |
| dept-d 数据平台部 | 4 | 特征/评估，被回收时的受害者或受益者 |

**Volcano 自带的 `default` 队列不用、也不展示。** 准入交给 Kueue 之后，配额只认 `ClusterQueue`，
而 `default` 没有对应的 ClusterQueue，它既不能承载部门配额、也给不出准入语义，留在页面上只会让人以为
还有第五个可分配的池子。所以队列视图只出 `dept-*`（`root` 是聚合根、`default` 是兜底队列，两者都剔除），
提交接口也只接受有 `lq-<queue>` 的部门队列。

这条也顺手修掉了一个旧问题：`kueue-infer-4p` 早期没带队列注解，PodGroup 落在 `spec.queue=default`，
8 张卡记在 default 头上、部门配额失效。现在的做法不再依赖「报警」，而是**提交时就把队列写进 PodGroup**
（控制台建 PodGroup 时显式写 `spec.queue=<部门队列>`），default 从一开始就不会被用到。

**为什么是"不展示"而不是"删掉"**：Volcano 的准入 webhook 直接拒绝删除它——

```
Error from server: admission webhook "validatequeue.volcano.sh" denied the request: `default` queue can not be deleted
```

它是 Volcano 的兜底队列（未指定队列的工作负载都会落进去），删不掉也不该删；能做的两件事都做了：
提交链路不再往它里面投作业，控制台视图不再展示它。

配额之和 = **22**（8+4+6+4），总卡数 24。`ΣnominalQuota < 总卡数` 是这个设计的地基：部门队列之间
可以互相借，但**不超卖**——任何时刻四个人加起来最多就是 22 张，剩下 2 张是应急余量（节点抖动、
重调度时用得上）。代价是这 2 张在配额视图里不属于任何人，出现"集群有 2 卡空闲、队列却说没额度"时
要能解释清楚。一个部门理论上可以借满整个 cohort（所以"借入封顶"这条曾配过 `borrowingLimit`，第四版已删除，
改为以集群上限为准：有空闲就借，不做人均硬顶）。别人要拿回自己的份额仍靠 `reclaimWithinCohort=Any`
（不看优先级，一要就收）。实测与副作用见 `docs/04` §5.1。

**如果配额之和 > 集群总卡数会怎样**：不会报错，也不会崩溃，只是"许诺过热"——每个队列都以为自己
最多能到配额上限，实际只有 24 卡可分，于是先到先得，后到的队列在 `allocated` 达不到自己的配额时
表现为长时间 Pending。**这时原因不是配额不足，而是集群没有空闲卡**：控制台把它归到 `gang`
（"整组需求 > 集群空闲"），而**不是**单列一个"集群容量"原因——早期文档曾承诺过这样一个 code，
实际代码里从未实现，现已按实现校正。实践建议：`ΣnominalQuota ≤ 总卡数`，并留几卡应急余量
（本项目 22/24，就是这个取舍；早期是 24/24 顶满，后来把 dept-c 从 8 降到 6）。

**borrowed / lendable 为什么要推导**：Volcano 只暴露 `allocated` 与 `deserved`，没有"借了多少"这个字段。
控制台的规则是：

```
borrowed = max(allocated - quota, 0)  # 用的比本队列配额还多 → 多出来的才是借的
lendable = max(quota - allocated, 0)  # 配额内还空着 → 可被别人借走的量
```

**基准为什么是配额（nominalQuota）而不是 deserved**（口径已按原型校正过一次）：

- 原型里的借用定义就是「超过配额上限」：`dept-a 配额 8、已用 10 → 借用 2`，占用条上超出的那一段画斜纹；
  如果基准换成 deserved，同一个状态会被算成另一种数，跟原型对不上。
- 真实集群上 deserved 也不适合当基准：v1.12 的 proportion 只把 `deserved` 回写到 `root` 队列，
  叶子队列的 `spec.deserved` 常年为空；早前拿 `guarantee` 填这个空，`dept-a` 明明只在配额内用了 4 张，
  也会显示「借用 4 张」——把「配额内正常占用」误报成借用。
- `deserved` 仍然显示，但只作为「调度器当前算出来的份额参考」，不参与借入/可借出判定。
  所以界面上 borrowed 读作「超出自己配额上限、从别人空位里拿的部分」，而具体从哪家拿的，Volcano 不记录。

## 5. 排队原因分类器

`backend/reason.go` 按固定优先级判定，先命中先返回，每条都带 `evidence` 列表（前端弹窗直接展示）。
下面是**代码里的真实顺序**（评审修过一轮，早期文档写的四条已经不准）：

| # | Code | 结论 | 判定 |
|---|---|---|---|
| 0 | `orphan` | 无宿主 PodGroup | `ownerReferences` 里找不到 `kind=Job`，副本/卡数无从反算 |
| 0.1 | `suspend` | Kueue 准入等待 | `kind=Job` 且 Pod 数为 0 且 `spec.suspend=true`（或 phase=Pending）。该分支内还会升级成 `frozen`（队列 Hold）或 `preempted`（曾有抢占记录），二者处置方向完全不同 |
| 0.2 | `failed` | 已失败（终态） | 终态优先于一切排队归因：作业已失败，不该再按"资源等待"解释 |
| 0.3 | `succeeded` | 已完成（终态） | 同上 |
| 1 | `running` | 已调度 | `phase=Running` 或 `running >= minMember` |
| 1.1 | `frozen` | 队列冻结 | `status.state ∈ {Closed, Closing}`（`Unknown` 不算，新建队列还没补状态） |
| 1.5 | `quota` | 配额不足（Kueue 原话） | `QuotaReserved.reason=WaitingForQuota` 时直接用 Kueue 的 message，连缺几张、卡在哪个 flavor 都是原文 |
| 2 | `affinity` | 亲和性不满足 | 逐节点匹配后候选数为 0 |
| 3 | `gang` | Gang 无法满足 | 整组 `minMember × 卡数` 超过集群空闲，或单节点放不下这么多 Pod |
| 3.5 | `admitted` | 已准入待落地 | Workload 已 Admitted、Pod 已创建但 `running < minMember`：卡在 Volcano 的 gang，不是配额问题 |
| 4 | `quota` | 配额不足（本队列估算） | `allocated + 整组需求 > 配额（nominalQuota）` |
| 5 | `waiting` | 资源等待 | 其余情况，通常是碎片导致的短暂等待 |

共 **12 个 code**（早期文档写"八类"是按第一版估的，之后陆续加了 `admitted` / `preempted` /
`failed` / `succeeded`）。`preempted` 只在 0.1 分支里产出，表里不单列一行——它不是一条独立判定，
而是「suspend 的成因之一」。

`admitted` 是这轮新加的一类，起因是实机现场：dept-b 的 8 卡作业被 Kueue **准入成功**（走 cohort 借用），
但 Volcano 凑不齐 gang，8 个 Pod 全 Pending——旧分类器只看 `nominalQuota=4 < 8` 就报"配额不足"，
把"准入"和"落地"混成一件事。现在准入过了就明说准入过了，剩下的用落地口径解释。

**`evidence` 只写这条作业自身的事实**（对象 phase / 计数 / 可直接跑的命令），不写通用原理。
早期 `admitted` 分支末尾挂过一句"准入与落地是两层：Kueue 决定能不能进、Volcano 决定落到哪张卡上"，
标题那句已经说清了，这类教科书句只会稀释事实，已删。

几个顺序是有讲究的：

- **`running` 必须在 `frozen` 之前**：冻结只拦新任务入队，放反了就会出现「队列一冻结，正在跑的任务被标
  成队列冻结」，恰好把要演示的语义讲反（这个 bug 早期版本真有）。
- **`suspend` 必须在 `gang`/`quota` 之前**：Kueue 还没准入时 Pod 都不存在，去算 gang 是在解释一个
  不存在的调度过程。
- **配额按整组比，不按单 Pod**：6 Pod × 1 卡塞进 `nominalQuota=4` 的队列，第一个 Pod 放得进去、整组永远
  放不进去——这才是配额不足的真实形态。
- **`preempted` 必须排在 `quota` 之前**：被抢走的作业此刻也在 `WaitingForQuota`，但"被抢走之后重排"
  和"一开始就没配额"是两件事。前者说明份额被别的队列收回了，后者说明该扩配额；顺序放反，用户就会
  在 `kubectl describe` 里读到 `Preempted`、在页面上读到"配额不足"，以为两边在说两件事。

**"配额不足"必须说清卡在哪一层**（`quotaHeadroom`）：`nominalQuota` 用满时，只要集群还有空闲卡、
队列又没撞上 cohort 上限，就会走借用（第四版已删 `borrowingLimit`，借入量以集群上限为准）；
只有当**整个集群都没空闲卡**时，才是真的"再等也进不来"。实测 dept-a 借满后自己的 8 卡作业 Pending，
文案若只说"配额不足"，处置方向就错了——要说清是"自己配额满、可借但集群无空卡"。旧的
"`nominal + borrowingLimit` 打满即借入硬顶"整段结论已随字段删除失效。

**能力边界（诚实版，比早期文档收窄）**：分类器**没有**读 `PodGroup.status.conditions` 来决定 code，
conditions 只是被解析进结构体、在详情弹窗里展示给用户自己看；也没有读 k8s Event 的 reason 做归因。
早期文档写过"Volcano 给出的原因优先于我们的推断"，那句话目前**不成立**，属于待补能力。

同理，**亲和性判定目前只支持 `nodeSelector`**：`parseSchedulingHints` 只解析 `nodeSelector`，
`Affinity` 与 `Taints` 恒为空，`reason.go` 里的 `matchNodeAffinity` 虽然写了 `In/NotIn/Exists`
三种算子，但入参永远是 nil，走不到。也就是说：

| 场景 | 当前结论 | 是否正确 |
| --- | --- | --- |
| `nodeSelector: topology.zone=az3`（无此节点） | `affinity` | 正确 |
| `nodeAffinity: network.class In [rdma]` 却排不上 | `gang` / `quota` / `waiting` | **可能误判**，属已知限制 |
| Pod 带 `NoSchedule` 容忍、但节点有 taint | 不会因此判 `affinity` | 未建模 |
| Kueue 的 batch Job 带 `nodeSelector` | 不解析，按资源原因解释 | **可能误判**，属已知限制 |

补这块是纯函数工作量（`In/NotIn/Exists/DoesNotExist` + taint 匹配），但**在补完并写测试之前，文档按现在
的实际能力说**。

## 6. 任务状态机

任务状态不是一个字段，是**三层对象各自推进、再由控制台折算成一层显示态**。搞清楚这三层，
才能回答"为什么任务显示 Pending，但 Pod 已经在跑了"这类问题。

### 6.1 三层真实状态机

```
【准入层】Kueue Workload（只在 Kueue 管的 batch Job 上存在）
   pending ──配额够──► quotaReserved ──► admitted
      │                    │                │
      └──配额不足──┐        └──被抢占──┐     └──作业结束──► finished
                  ▼                  ▼
              (停在 pending)      (回到 pending，重排队)
   └─ 现象：Job.spec.suspend=true，Pod 数为 0

【调度层】batch/v1 Job / PodGroup（vcjob 不采集，任务主体只有 batch Job）
   Pending ──入队──► Inqueue ──gang 满足、卡够──► Running ──► Completed
      │                  │                          │
      │                  └──放不下（冻结/亲和/gang/配额）── 停在 Inqueue
      └──被抢占 / backoffLimit 内重试─────────────────► Running
                                                       └──► Failed（BackoffLimitExceeded）

【运行层】Pod
   Pending（未绑定） ──调度成功──► Running ──► Succeeded / Failed
        └─ 关键判据：spec.nodeName 非空 == 这张卡真的被占了
```

三层之间是**因果链而不是同一件事**：Kueue 准入决定"能不能创建 Pod"，Volcano 的 gang 决定"这一批 Pod
能不能同时放下"，Pod 的 `nodeName` 决定"卡到底有没有被占"。所以会出现合法的中间态：
`Workload=admitted + Job Inqueue + Pod Pending`（准入过了但 gang 还差两个 Pod）——这时任务**没有**占卡。

### 6.2 状态迁移与"谁在推"

| 从 → 到 | 触发者 | 判断依据（可 `kubectl` 复核） |
| --- | --- | --- |
| （无）→ Job `Pending` | 用户提交 / 控制台提交 | 对象已存在，PodGroup 已建，Pod 还没建 |
| `Pending` → `Inqueue` | volcano-scheduler 的 enqueue 动作 | `PodGroup.status.phase=Inqueue` |
| `Inqueue` → `Running` | volcano-scheduler session | PodGroup `phase=Running`，Pod 全部 `Running` 且有 `nodeName` |
| `Running` → `Completed` | **batch Job controller** | `Job.status.conditions[Complete]=True`，`succeeded=replicas` |
| 任意 → `Failed` | **batch Job controller**（`backoffLimit` 用尽） | `Job.status.conditions[Failed]=True`，reason `BackoffLimitExceeded` |
| `Pending` ↔ `Inqueue`（被驱逐） | volcano-scheduler 抢占 / TDM `shuffle` | Pod 被删、PodGroup 回 `Inqueue`，Event 里有 `preempt` |
| batch Job `Suspended=true` | Kueue | `Job.spec.suspend=true`、`status.active=0`、无 Pod |

早期表里写的"VolcanoJob controller 推 `Restarting` / `Aborted`"随 vcjob 采集删除一并作废：
batch Job 没有这两个相位，重试体现为 Pod 重建、耗尽 `backoffLimit` 后直接 `Failed`。

**卡是什么时候被占、什么时候释放**：只有 Pod 绑定了节点（`spec.nodeName` 非空）才真正占卡，
`Inqueue` 和 `Pending` 阶段不占。释放发生在 Pod 被删除或进入 `Succeeded`/`Failed`——控制台的快照
**会过滤掉终态 Pod**，所以完成/失败的 Pod 不再计入任务卡数，这也是"任务 8 卡变成了 0 卡"的正当解释。

### 6.3 控制台怎么折算（`apiJob.State`）

控制台不自己发明状态，只做两件事：**取字段**与**必要时降级兜底**。

| 输出态 | 来源 | 说明 |
| --- | --- | --- |
| `Pending` | batch Job 折算（`batchJobPhase()`） | 字段为空时兜底为 Pending（比空字符串诚实） |
| `Inqueue` / `Running` | PodGroup `status.phase` 原值 | 调度层相位透传，不做语义改写 |
| `Completing` / `Completed` / `Failed` | batch Job 折算（`Complete=True` / `Failed=True`） | 终态由 Job controller 给，控制台只翻译 |
| `Preempted` | 控制台**推断**：`recentPreempt(job)` 命中且原态是 Pending/Restarting/Inqueue | 这是唯一一个集群里不存在的显示态，前端必须标注"推断" |
| `Job（无宿主）` | 宿主找不到的 PodGroup 打 `Orphan=true` | 状态照实给，但原因码固定 `orphan`，不参与排队归因 |

batch Job 的折算规则写死在 `batchJobPhase()`：`Failed=True → Failed`、`Complete=True → Completed`、
`Suspended=True → Pending`、`status.ready>0 → Running`、其余 `Pending`。两处都踩过坑：

- **`Suspended → Pending` 是必须的**：`status.active=0` 既可能是"刚创建还没调度"，也可能是"Kueue 卡着
  不让建"，只有读 `spec.suspend` 才能区分，否则界面上会把一个根本没被准入的作业画成"已调度"。
- **判 `Running` 必须用 `status.ready` 而不是 `status.active`**：`active` 只表示 Pod 对象已创建，被 Volcano
  接住、还卡在 gang 里的 Pending Pod 同样计入 `active`。用 `active` 判会把"8 个 Pod 全 Pending"显示成
  "已调度"，正好把上面 `admitted` / `gang` 的归因整段绕过去（本轮实测抓到的就是这个）。

### 6.4 状态与原因是两个正交维度

这是本控制台和原型最大的结构差异：原型只有一个 `state` 字段，把"在排队"和"为什么排队"混在一起。

```
             │ suspended  冻结  亲和   gang   配额   其他
Pending      │ 准入等待    队列冻结  —     —      —     资源等待
Inqueue      │    —       队列冻结 亲和   gang   配额   资源等待
Running      │    —         —      —     —      —     已调度
```

- **状态是事实**（集群里能查到），**原因是解释**（`reason.go` 算出来，带 evidence）；
- 两者组合后才是用户要的答案："`Inqueue` + `配额不足：nominalQuota=4 已分配 4`"；
- 只给状态会逼用户自己猜，只给原因会丢掉"到底有没有在跑"，所以详情弹窗里两栏都显示。

### 6.5 四个已知的坑（都是实机踩过的）

1. **把 `suspend` 当"刚创建"**：批量提交后 Kueue 没准入，界面上 20 个作业整整齐齐显示"已调度/无 Pod"，
   实际一张卡都没占。必须读 `spec.suspend` + Pod 数为 0 才能归到"准入等待"。
2. **用 `minMember` 当副本数**：`minMember` 是 gang 的**下限**（可以小于副本数），拿它算卡数会偏小，
   这也是"任务 0 卡但节点显示已用 8 卡"的来源之一。副本数一律数 Pod。
3. **完成态 Pod 被算进已用**：终态 Pod 还在 etcd 里，如果不过滤，`kueue-infer-4p` 跑完后会永远显示
   占着 8 张卡，与节点侧对不上。
4. **`Restarting` 被当成失败**：Volcano 的重试是正常的，`Restarting` 期间 Pod 会短暂消失，
   这时报 `Failed` 会误导人去重提交作业——它下一轮就会回到 `Running`。

## 7. 事件时间线

Volcano 没有事件流 API，时间线由多路合并（每条带 `source`，前端用不同颜色区分），**按时间倒序插入**。
**口径：事件只围绕 PodGroup**——PodGroup 的相位与 gang 结论是调度层的账本；Job 与 Pod 的状态变化不进这条线。

| source | 来源 | 例子 |
|---|---|---|
| `podgroup-diff` | 每轮快照里 `PodGroup.status.phase` 的变化 | "at6 进入队列：需 4 张卡，等 gang 满足与卡位空出"、"at11 绑定至 gpu-node-01、gpu-node-02，占用 2 张卡"（注解未回写时只报节点）→ "at11 卡位落定：gpu-node-01 卡位 #1、gpu-node-02 卡位 #6，占用 2 张卡"、"at7 整组结束，回收 2 张卡（原占 gpu-node-02 卡位 #1-#2）" |
| `volcano-condition` | PodGroup condition 变化（Unschedulable） | "train-b gang 无法满足：缺 4 张" |
| `k8s-event` | 原生 `events.k8s.io` 中 **InvolvedObject.Kind=PodGroup** 的事件 | "gang 状态：整组还没凑齐" |
| `kueue-condition` | Workload 的 `Evicted` / `Preempted` 条件（落点为「PodGroup 被收回」） | "trrain-test-2 的 PodGroup 被队列 dept-b 抢占（cohort 内回收）：回收 8 张卡…" |

**每条 PodGroup 事件都要带卡数**：占用几张、需要几张、回收几张，是调度事件里最常被追问的一项
（"这一次吃了一整台还是半台"）。取数规则是 `jobCards()`：优先用真实 Pod 请求求和（Pod 是唯一真占卡的对象），
Pod 还没出现（等准入、等 gang）时退回 `minMember`（或副本数）× 单 Pod 卡数，避免写出"需 0 张卡"。
`meta` 里同时给出"合计 N 张卡"，便于和队列分配量交叉核对。

**被抢占为什么要单独一路（`kueue-condition`）**：k8s Event 一小时就过期，而"这个作业是被抢走的"
是必须长期追得到的事实。只靠 Event 的话，时间线上很快只剩"Pending → 等配额"，读者看不出它曾经在跑，
于是控制台的"配额不足"和 `kubectl describe` 里的 `Preempted` 看起来像在说两件事。
这一路直接读 Workload 的 `Evicted=True` / `Preempted=True`（`applyPreemption`），
事件时间取条件里的 `lastTransitionTime`（真实抢占时刻），并且：
- 只认 `preempt` / `reclamation` 语义的驱逐——`PodsReadyTimeout` 也是 `Evicted`，但它不是被抢走；
- 抢占方（`preemptor path: /gpu-cohort/cq-dept-b` → `dept-b`）从原文里抠出来，不用"按优先级猜"；
- k8s 里那条英文 `Stopped … Preempted to accommodate …` 被显式跳过，同一次抢占只留一条中文记录。

**只留 PodGroup（2026-12-16 口径收敛）**：事件页原先还混着节点卡位变化（`节点 gpu-node-01 卡位占用 7→8`）、
逐 Pod 的调度流水（`Successfully assigned … to …`）、Job 的 `Created/Completed/Failed`、队列 allocated 数字跳动、
Kueue Workload 名字变更。这些都不回答"这个 PodGroup 为什么没落地"，只负责把真正有用的几条挤到第二屏。
现在 `eventStore.add()` 入口只放行一个 `kind`：

| 保留 | 说明 |
|---|---|
| `podgroup` | PodGroup 相位变化（Inqueue → Running）、gang 无法满足（Volcano 的 Unschedulable，已翻译成"缺几张卡"）、PodGroup 被抢占/回收、PodGroup 对象自己的 k8s 事件 |

**Job 与 Pod 的状态变化一律不进**：`batch Job` 的 `Completed/Failed`、`spec.suspend` 翻转属于作业对象生命周期，
作业行已有状态与原因；Pod 的绑定/启停/驱逐属于 `kubectl describe`。节点、队列、Workload 同理
（节点看「节点与卡位」页，队列动作看「操作记录」）。
落点上还有一条：抢占不再按"受害 Pod"聚合上报，而是写成"某个 PodGroup 被收回"——Pod 的增减只是它的结果。
过滤放在 `add()` 而不是展示层，环形缓冲里也不再存这些，翻页与计数不会被稀释。

`podgroup` 那类结论只对**还在排队**的 PodGroup 成立：宿主作业已 `Completed`/`Failed`，或已经有 Pod 跑起来时，
PodGroup 上残留的 `Unschedulable` 是它当初排队留下的历史，再刷一条「整组放不下」等于把历史当现状
（还会配上「集群空闲 16 张却放不下」这种自相矛盾的话），所以这两类直接跳过。

**时间线只显示 `msg`，不显示 subject**：所以每条翻译后的句子都自带作业名（"trrain-test-2 gang 无法满足：
缺 8 张"），PodGroup 的事件也统一写成"gang 状态：整组已就绪 / 整组还没凑齐"，不会出现
"Pod 调度失败"这种不知道在说谁的句子。

**为什么必须多路合并、而不是只放 k8s Event**：信息在两个地方，缺一类就讲不清因果——
k8s Event（PodGroup 那几条）说得短、一小时就过期，PodGroup condition 会说 `Unschedulable: 配额不够`
（调度器自己的判断），`podgroup-diff` 才能抓到**没有 Event 的相位变化**（例如 PodGroup 从 Pending 直接进 Inqueue、
或者 Pod 还没创建就已经在排队）。
Workload 的 `Evicted/Preempted` 条件则是抢占的唯一长期账本（见上一段），它把结论落在"哪个 PodGroup 被收回"上。

**为什么每条都带 source、为什么按时间倒序**：source 是为了让用户分清"这是集群说的（可信）"和
"这是控制台推出来的（可能不准）"，不把推断伪装成事实；倒序是因为运维看时间线永远只关心最近发生了什么，
最早的记录价值最低。早期版本用头插，结果 16:15 排在 17:36 前面，等于把因果讲反了。

### 7.1 操作记录不在这条时间线上（后续修正）

早期还有一个 `console-action` 源，把控制台的写操作也塞进事件流。结果是**一次冻结出现两条事件**：
`handleQueueState` patch 完 `stopPolicy` 当场记一条 `console-action`，下一轮快照 `diff` 又看到
`state` 从 `Open` 变 `Closed`，再记一条（当时还叫 `console-diff`）——相差一个刷新周期，页面上看着像点了两下，
或者像"解冻又冻回去"。

现在的划分：

| | 调度事件（`/api/events`、原型「调度事件」页） | 操作记录（`/api/audit`、`/audit.html`） |
|---|---|---|
| 回答 | PodGroup 在调度层发生了**什么**、为什么 | **谁**在控制台上做了什么 |
| 来源 | `podgroup-diff` / `k8s-event`（仅 PodGroup）/ `volcano-condition` / `kueue-condition` | 写接口自己记（`audit.go`） |
| 一次冻结 | **0 条**（队列变化不属于调度事件） | 1 条（谁点的、目标 `queue/dept-a`、结果 ok） |
| 存储 | 内存环形缓冲 400 条 | 内存环形缓冲 500 条 + `/var/log/gpu-console-audit.log`（JSON Lines） |

操作记录用 JSON Lines 落盘是刻意的：一行一条，`tail`、`grep`、`jq`、`logrotate` 都不用额外适配；
详情字段是**纯文本**（`plainText()` 去掉 `<b>` 之类标签），因为事件流要渲染 HTML、审计日志不该带标签。
入口在侧栏「操作记录」（由 `live.js` 运行时 append，`index.html` 一个字不改）。

时间统一走 `eventTime()`：`lastTimestamp → firstTimestamp → eventTime → creationTimestamp` 依次取第一个
非零值。早期版本直接格式化 `lastTimestamp`，k8s 里时有时无，于是时间线出现 `1/1/1 08:05:43` 这种
零值时间（评审 P1-2）。

控件侧的写操作全部走真实 API，没有一条是"只改前端"（`docs/03` 的 G 段有完整对照）：

| 操作 | 真实动作 | 为什么这样做 |
|---|---|---|
| 置顶 | patch `Workload.spec.priority`（Kueue 准入/抢占）+ `PodGroup.spec.priorityClassName`（Volcano gang 排序） | 只改 PodGroup 不生效：Kueue 只认 Workload 的优先级。PodGroup 没有 `spec.priority` 字段（CRD 里只有 `priorityClassName`）；batch Job 的 `spec.template` 不可变，服务端会拒，所以优先级进模板只能在提交时做 |
| 驱逐 | 删除该作业的 Pod（`volcano.sh/job-name` 与 `job-name` 两种标签都查） | 由控制器重建并重新排队；没有 Pod 可删时返回 409，不报假成功 |
| 冻结 / 解冻 | patch `Queue.status.state`（v1.12 起 `spec.state` 已移除） | 原生语义：拦新任务，不动已在跑的 |
| 新建队列 | `POST /api/queues` | 部门名进 annotation（label 值必须 ASCII，真 apiserver 会拒绝中文） |
| 改配额 | `POST /api/queues/{name}/capability` | 用实时 Get 校验存在性，避免刚建的队列还没进快照就 404 |
| 提交作业 | `POST /api/jobs`：先建 `PodGroup`（minMember/queue/priorityClassName，`minResources` 只写 cpu/memory，**不写 GPU**），再建 `batch/v1 Job(spec.suspend=true)`（label `kueue.x-k8s.io/queue-name=lq-<queue>`、Pod 注解 `scheduling.k8s.io/group-name`、`schedulerName=volcano`），最后把 PodGroup 的 `ownerReferences` 指回 Job。落点意图只有一种语义：`networkPreference`（表单唯一暴露的偏好）与 `zonePreference`（API 保留）都**只写注解**，交给 `zoneaware` 打分；控制台不再产生任何 `nodeSelector`，也没有 `zoneHard` | 准入交给 Kueue：Job 一落地就是 suspend，拿不到配额就不会有 Pod。故意不做硬约束——一旦写 `nodeSelector`，候选节点在打分之前就被砍成一个区，插件等于空转。`minResources` 不写 GPU 是因为 Volcano `proportion` 会把 `minResources` 当入队额度，与队列 `weight` 份额比，导致「Kueue 已准入但 Pod 永不落地」（见 `docs/10` 第 4 条） |

错误语义统一：参数非法 400、对象不存在 404、状态冲突（队列冻结 / 无 Pod 可删）409、
真实故障 500。评审抓到过 `{"state":"Bogus"}` 被原样写进集群（200），现在有白名单。

## 8. 卡位（slot）模型

原型里每台机器画 8 个卡位，用颜色区分 used/reserved/fault。真实系统里：

- K8s 的资源账本只知道"这台节点还剩几张卡"，**`Pod.spec` 里没有任何物理 index**；
- 但"哪个 Pod 拿到哪几个 deviceID"并非无处可查：kubelet 自己在记，官方出口是 **PodResources API**
  （`/var/lib/kubelet/pod-resources/kubelet.sock` 的 `List()`，DCGM exporter 等监控组件都靠它）；
- 所以 `fake-gpu` 这个 DaemonSet 里多起了一个只读循环：每 5s 问 kubelet 要一次账本，把
  `{"<ns>/<pod>": ["fake-gpu-03","fake-gpu-05"]}` 用 merge patch 写到**节点注解** `gpu-pool.fake/alloc` 上；
- 控制台画卡位时优先按这个注解落位（`api.go` 的 `parseAllocAnnotation`），所以卡位会**不连续**——
  这正是真实集群的样子，物理卡号本来就不保证从 #1 开始；
- 注解缺失或某个 Pod 还没进账（agent 5s 一轮，有秒级滞后）时退回"按 Pod 请求数顺序填充"，宁可降级
  也不让页面出现"有 Pod 在跑、卡位却全空"；
- **设备级故障**走第二个注解 `gpu-pool.fake/unhealthy`（形如 `["fake-gpu-05"]`）：被点名的卡那一格标红，
  同节点其余空格照样是 `free`，`free` 计数也会扣掉坏卡（否则页面上会出现"8 格里 1 格红、旁边写 free 8"）。
  这一格**优先于"被占"**渲染——卡坏了就该红，上面有 Pod 也是红的；顺序填充也会跳过坏卡，
  因为 kubelet 不会把卡分给 Unhealthy 的设备。
- 节点级故障（`Node.Ready == False`）没有权威的"哪张卡坏了"，才退回整排标红。
- **为什么不直接让 device plugin 报 `Unhealthy`**：那是真的，但 kubelet 会立刻把该卡从 allocatable 摘掉，
  节点可用卡数 8→7、卡位图当场少一格。演示要看的是"8 格里哪一格坏"，不是"节点少了一张卡"，
  所以健康信号走旁路注解、不动容量。这两件事在真实集群里是同一个信号的两个结果，取舍记在 `docs/10`。

**没走的两条路**（技术判断记录在 `docs/02`）：

- **nvml-mock / LD_PRELOAD 假库**：它伪造的是"容器里看得见什么"，拿不到"谁占了哪张卡"的分配事实；
  除非让 mock 去读 `NVIDIA_VISIBLE_DEVICES`，那信息源是 env，NVML 只是装饰。
- **调度器侧分配 + 注解（HAMi / volcano-vgpu 路线）**：能拿到卡号还能做 vGPU 切分与拓扑亲和，代价是
  要把"哪张卡归谁"的决定权从 kubelet 搬到调度器（节点改报虚拟卡池、webhook 注入 env、注解 GC 与账本重建），
  演示阶段不值得，留在演进路线里。

**为什么明知"逻辑槽位"曾经不严谨也要画**：卡位图是原型的主视觉，也是运维判断"这台机器还能塞几个 Pod"最快的
入口。完全照 API 只给一个"剩 5 张"，信息量反而不如 8 个小格。现在的做法是**画准**（真实 deviceID 落位），
同时保留降级路径与 `reserved` 不画的原则（见 §11 第 7 条）。

## 9. 前端约束

作业要求"不得修改原型 index.html"。执行方式是**结构、布局、配色与注释全部保持原型原样**，
只做两处必要的观感/接入调整：

1. `<title>` 从"算力池调度控制台 · 原型"去掉"· 原型"——线上这个页面就是控制台本身，标题里挂"原型"
   会让人误会数据是假的；
2. 在原型自己的 `<script>` 之后、`</body>` 之前加一行 `<script src="/live.js"></script>`——这是数据层的入口。

**为什么脚本标签直接写在文件里，而不是服务端注入**：早一版曾用"响应时往 `</body>` 前注入一行 script"
的办法，为的是保住"页面字节未改"这条证据。代价是后端里多了一段 HTML 改写逻辑、多一份"注入后的页面"
与"磁盘上的页面"两个真相，还要靠一条 SHA256 断言去守它——为一个已经放宽的约束，换来一处最容易出隐 bug
的地方（改写位置错了、重复注入、`</body>` 大小写、缓冲区切片）。现在标签就写在页面上，后端只做
`go:embed` + `http.FileServer`，请求进来是什么、出去就是什么，没有中间态。代价是"一个字节没改"这句话
不再成立，但那个约束本身已经被用户放宽为"页面元素一致即可"，留着它反而是自欺。

数据怎么进去：原型用 `var` 声明了 `NODES / QUEUES / JOBS / EVENTS`，它们在 window 上，可以整体赋值。
`live.js` 拿到 `/api/web` 的返回后替换这四个数组，再调原型自己的
`renderBars / renderQueues / renderJobs / renderNodes / renderTimeline` 重画。
渲染逻辑一行没复制、没重写——页面上每一个像素都由原型的函数画出来。

**页面结构的回归怎么守**：不靠测试，靠 `live.js` 自己——它依赖的四个数组和 `render*` 函数都在启动时检查，
缺一个就在页面上打一行红色提示并停掉轮询（`assertPrototype()`），比一条只读文件字符串的断言更贴近真实故障。

**为什么能让 `live.js` 接管动作按钮**：原型里的按钮写的是 `onclick="alert('原型示意：…')"`。
占位是原型留给实现者的，`live.js` 在每次渲染后用 `querySelectorAll('[onclick*="原型示意"]')` 找到它们，
把 handler 换成真实接口调用（新建队列 / 改配额 / 冻结 / 置顶 / 驱逐 / 提交任务 / 导出 / 刷新）。
这既没有改 markup，也让页面上不存在"点了只弹一句话"的假按钮。

**只有三处是运行时校正，不是加新 UI**（都是为了让页面不撒谎）：

1. 侧边栏"产品原型 · 数据为示意 / 不作为真实调度状态"——在真数据页上这句话是假的，替换成"真实集群 · 每 3 秒轮询"；
2. 队列页那段 code-box 里写死的借用流水（`dept-a used=10，向 dept-d 借 2 张`）——按当前真实账本重新生成；
3. 节点图例里的"预留（gang 待满足）"——K8s 没有 `reserved` 这个卡位状态，隐藏；队列表头"借出"改成"可借出"，
   因为 Volcano 不记录谁借给了谁，能给出的只有"本队列还剩多少可被借用"。

除这三处外，排版、颜色、间距、文案结构、五张卡片的信息结构全部保持原型原样。

**数据契约反过来跟着原型走**：`webapi.go` 把集群快照翻译成原型自己的字段形状
（`QUEUES{name,dept,cap,used,lend,borrow,queued,state}`、`JOBS{name,queue,gpu,pods,min,prio,state,node,time,reason}`、
`NODES{name,model,zone,net,slots[]}`、`EVENTS{t,lv,msg,meta}`、`kpi`、`warnings`），
页面不需要知道 K8s 对象长什么样，也不需要为字段改名去动渲染代码。

**为什么用 `go:embed` 而不是把静态文件丢进镜像**：部署只有"一个二进制 + 一个 kubeconfig"，
升级就是替换文件、重启 systemd，没有第二个东西会不同步。

**两套接口为什么并存**：`/api/overview|queues|jobs|nodes|workloads|events`（`api.go`）是自描述视图模型，
字段带单位、带 `reason` 的完整证据链，供脚本与答辩追问时直接读；`/api/web`（`webapi.go`）是给原型页面的
窄接口，字段为了贴合原型而做了裁剪。两者共用同一份快照，**不允许各自去查集群**——否则同一次刷新里两个
接口可能给出不同读数，那是这个项目最不能接受的错。

## 10. 失败与降级（都是实机上真见过的场景）

- **apiserver 不可达**（云主机被回收、安全组变动、控制台先于集群启动）：首个快照拿不到时接口返回
  **503** `{"error":"集群快照尚未就绪: …"}`，页面顶部显示原因，而不是渲染一片 0。**不会**伪造空数据——
  空数据会被读成"集群空了"。已有快照之后再断连，则继续用上一份快照服务并标注采集时间。
  本轮排查就是这么定位的：`Test-NetConnection 180.184.175.138:6443 → False`，503 是集群没了，不是代码坏了。
- **写操作失败**：错误原样透出到前端 toast，事件流记一条，不做乐观更新；`deleted=0` 这种"看起来成功"
  的情况按 409/500 处理。
- **Kueue 未安装 / CRD 只有 v1beta1**：Workload 列表为空或降级到 v1beta1，不影响其它功能；
  `/api/meta` 会暴露实际命中的 `workloadApiVersion`。
- **Volcano 未安装**：Queue/PodGroup 相关接口返回空集合并提示，整个控制台不挂。
- **历史遗留脏数据**（节点重启导致 `Failed`/`Unknown` 的 Job 与 Pod）：控制台照实显示，并给出正确归因
  （`suspend` / `NotEnoughResources`），不替用户清理集群资源——那是用户资产（见 `09` §8）。

**为什么断连时返回 503 而不是空页面/空数组**：这两种"看起来正常"的降级是本项目最反对的做法。空数据会被
读成"集群空了、作业都跑完了"，比报错危险得多；只有明确说"我拿不到数据"，用户才会去查集群。同一个道理
贯穿到写操作：不做乐观更新，错误原样透出，`deleted=0` 不算成功。

## 11. 设计决策与取舍（为什么不选另一条路）

面试里"你怎么做的"往往问的是"你为什么不那么做"。下表是全部关键取舍，每条都写了放弃的方案与代价——
代价不是缺点，是知情选择。

| # | 决策 | 放弃的方案 | 为什么 | 代价 / 边界 |
|---|---|---|---|---|
| 1 | 控制台是独立进程 + 单一二进制，跑在集群外 | 做成 Operator / CRD 自己存状态 | 观察者必须零侵入，否则数字说不清是集群的还是自己造的 | 需要 kubeconfig（实机是 admin，必须自建鉴权）；依赖外部网络 |
| 2 | 2 秒全量轮询 | watch / informer 增量 | 每次拿到的一定是完整快照，不会出现"页面值是旧缓存却无提示" | 集群上千节点要改 informer，是明确演进点 |
| 3 | 任务主体是宿主 `batch/v1 Job`（vcjob 已不采集） | 拿 PodGroup 当任务 | PodGroup 只有"调度要求"，没有副本/卡数/节点，用它当主体只能猜 | 必须解析 `ownerReferences` 与三套 label，逻辑变复杂 |
| 4 | 所有数量从 Pod 实算 | 读 spec 或 `minMember` 反推 | spec 是"想要"，Pod 是"真的"；作业里最容易被抓的就是拿 spec 报数 | 快照必须一次拿全 Pod，不能漏 namespace |
| 5 | CRD 版本做能力探测（v1beta2 → v1beta1），状态读 `status.state` | 写死某个版本 | 实机 CRD 只 served v1beta2，写死 v1beta1 会静默空列表；队列状态已从 spec 迁到 status | 每次启动多几次 discovery 调用 |
| 6 | 原因分类器 8 类、固定优先级、结论带 evidence | 只给"资源不足"一句话 | 确定性原因（冻结/亲和性/未准入）必须先报，否则用户会去扩容一个根本不缺卡的集群 | 规则要跟着 Volcano/Kueue 语义维护，升级要回归 |
| 7 | 借用/可借出按 `allocated` 与 `capability` 推导，界面标「推导」+ 斜纹 | 假装集群有 borrowed 字段；用 deserved 当基准 | Volcano 没有这个字段；用 deserved 会把配额内占用误算成借用（叶子队列 deserved 为空，回落 guarantee 更离谱） | 需自己承担"从谁家借的"说不清：Volcano 不记录来源 |
| 8 | 队列配额按**整组**需求比 capability | 按单 Pod 比 | 6 Pod × 1 卡进 cap=4 的队列，第一个放得进、整组永远放不进，这才是真实形态 | 需要先算 `minMember × gpuPerPod`，依赖 Pod 反算正确 |
| 9 | Σ配额 = 22 < 24，刻意不建第 5 个部门队列 | 每个队列都给 8 卡 | 许诺过热会让 Pending 原因错乱（看着有额度其实没卡）；作业也只要 4 个队列 | 平台可用卡被压到 2 张，属主动让出 |
| 10 | 事件多路合并并标 `source`，倒序 | 只展示 k8s Event | Event 缺"没有事件的变化"（队列分配量、Workload 准入），也答不了"这次改动是谁干的" | 多一路就多一处解析成本，时间格式要统一兜底 |
| 11 | 写操作直连 apiserver，不做乐观更新 | 前端先改再同步 | 显示必须等于集群真实状态，否则"点完看起来成功"是最坏的体验 | 交互没那么"顺滑"，每次都要等真实结果 |
| 12 | 断连返回 503 + 原因 | 返回空快照 | 空数据会被读成"集群空了"，比报错更危险 | 首屏不可用（但这是事实） |
| 13 | 卡位图按 kubelet 的 PodResources 账本落位 | 按请求数顺序猜，或只显示"剩余 N 张" | 卡位是原型主视觉，"第几张卡"在图上是可验证的事实更好；顺序猜会在多 Pod 场景下与真实占用对不上 | 多一个 DaemonSet 只读循环 + 节点注解（`gpu-pool.fake/alloc`），注解缺失时要能降级 |
| 14 | 前端复制一份到 `backend/web`，`go:embed` 打包 | 改原型 / 另起新 UI | 改原型违约；另画一套丢掉"同一个产品"的说服力；embed 让部署只剩一个文件 | 前端两份存在，需自律只改副本 |
| 15 | 状态原值透传，不自己造词（`Preempted` 是唯一例外且标注推断） | 把三层状态合并成一个简化枚举 | 集群里的 `Inqueue`/`Restarting`/`Aborting` 有诊断价值，压成"排队中"等于丢掉证据；`Preempted` 集群没有，所以只作为"推断"叠加，不覆盖原态 | 前端要处理的状态值变多，样式表要覆盖全（见 §6.3） |

| 16 | 队列准入交给 Kueue（`nominalQuota` + LocalQueue + Workload），Volcano 只管 gang 与落地 | 用 Volcano `Queue.capability` 当配额闸门 | 准入控制器的职责是"决定要不要创建 Pod"，这正是 Kueue 的位置；Volcano 的 capability 只影响份额与回收，不拦准入，拿它当闸门必然退化成"先建 Pod 再干等" | 作业对象要从 vcjob 换成 `batch Job(suspend)+PodGroup`（Kueue 没有 vcjob 集成）；CQ 必须同时覆盖 cpu/memory；两层配额要同步维护 |

两条贯穿全局的原则，写在最后：

1. **不显示拿不到的数字**：要么来自 API，要么是有公式且标注为推导；
2. **不为好看编状态**：集群没有的状态（reserved、物理 GPU index、假成功）一律不画。