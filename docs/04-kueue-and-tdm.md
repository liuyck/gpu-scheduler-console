# 04 · TDM 潮汐调度 与 Kueue × Volcano 分工

> **Kueue API 版本**：本仓库清单按 `kueue.x-k8s.io/v1beta2` 写。版本线是这样的：`v1beta2` 自 **v0.16**
> 起作为存储版本引入；**v0.20** 停止对外 serving `v1beta1`；**v0.21** 从 CRD 里彻底移除 `v1beta1`
> 并清理 `status.storedVersions`。本项目集群是 **v0.21.1**，只有 `v1beta2`，所以清单与代码探测都以
> `v1beta2` 为准、`v1beta1` 仅作兜底。（早期文档写"Kueue 0.10 之后只 served v1beta2"，是错的——
> v0.10 时代还没有 v1beta2。）
> 若在更老的集群上部署，把 `deploy/kueue/*.yaml` 里三处 apiVersion 换回 `v1beta1`，字段结构一致。查现场版本：
> `kubectl get crd workloads.kueue.x-k8s.io -o jsonpath='{.spec.versions[*].name}'`。

## 1. TDM 的真实语义（先纠正两个常见误解）

读 `volcano/pkg/scheduler/plugins/tdm/tdm.go`（v1.12.0）可以确认三件事：

| 事 | 事实 | 常见误解 |
|---|---|---|
| 时间窗格式 | `tdm.revocable-zone.<zone>: "HH:MM-HH:MM"`，布局是 `15:04`，**不是 cron**；起始 ≥ 结束时自动顺延到次日 | 写成 `0 8 * * *`（cron 表达式不会被解析，插件会退回默认值，等于时间窗失效） |
| 节点怎么算 revocable | 节点 **label** `volcano.sh/revocable-zone=<zone>` 有值即可（`node_info.go:setRevocableZone`） | 以为要 annotation，或以为要 `revocable-node=true` |
| 任务怎么被允许上这类节点 | 任务有 `volcano.sh/preemptable: "true"`（内部翻译成 `revocable-zone="*"`）或在 Pod/PodGroup 上显式写 `volcano.sh/revocable-zone` | 以为普通任务也能蹭上去 |

由此推出两个硬行为：

1. **窗口内**：该 zone 的节点只接受"声明了 revocable 语义"的任务（即 preemptable），普通任务会被
   `UnschedulableAndUnresolvable` 拒掉；**窗口外**：该 zone 的节点对**所有任务**都不可调度
   （包括 preemptable 任务），因为在 `availableRevocableZone` 里就直接返回错误。
2. **窗口关闭时**：`victimsFn` 把该 zone 上所有 `Running` 且 `Preemptable` 的任务列为 victim，
   按 job budget（`maxUnavailable` 优先，其次 `minAvailable`，都没有则每个 job 每轮 1 个 Pod）
   决定驱逐几个，并用 `tdm.evict.period`（本项目 1m）节流。

## 2. 本项目的潮汐设计：白天推理优先，夜间训练优先

集群有 3 个可调度节点：az1 两台（16 卡）、az2 一台（8 卡）。把它们当成两块"专属业务的地盘"。
（注意 k3s 环境里 `k3s-server` 也可调度，所以"节点"不等于"worker"；本段按标签分组，不按角色分组。）

分区按网络特性对齐：训练要跨机同步梯度，给 **rdma**（az1 的 01/02，16 卡）；推理是南北向小包、
单机内走 HCCS/NVLink，给 **tcp**（az2 的 03，8 卡）就够。

| zone | 节点 / 网络 | 专属业务 | 借给 K8s 的时间窗 | K8s 拿到的容量 |
|---|---|---|---|---|
| `gpu-train-pool`（az1） | gpu-node-01/02 · rdma | 训练平台（夜间正式训练） | `08:00-20:00` | 16 卡 |
| `gpu-infer-pool`（az2） | gpu-node-03 · tcp | 线上推理（白天高峰） | `20:00-08:00` | 8 卡 |

注意时间窗标在**专属业务机器**上，"窗口内"= 那台机器借给 K8s 的时段，所以两块地的窗口是互补的：

```
08:00 ────────────────────────────── 20:00 ────────────────────────────── 08:00
  az1（16卡·rdma）: 训练业务白天空闲 → 借给 K8s  │  az1 收回：训练业务正式跑，K8s 看不到
  az2（8卡·tcp）  : 推理业务独占，K8s 看不到     │  az2 借给 K8s：夜间训练在这跑
  → K8s 可用 16 卡                              → K8s 可用 8 卡
```

**白天推理优先**：推理业务独占 az2 的 8 卡，SLO 不受 K8s 批处理影响；K8s 拿到的是 az1 的 16 卡，
用来跑"可中断的推理扩容 / 数据预处理"这类不在乎 RDMA 的活。
**夜间训练优先**：训练业务收回 az1 的 16 卡跑正式训练；K8s 退到 az2 的 8 卡上跑夜间小训练。

借用方的需求与借出机的网络特性不必对齐——借出去的时段本来就是"专属业务的低谷"，
跑的都是可中断、规模小的活。真正要 RDMA 的大训练，本来就该落在专属训练时段。

一个训练作业如果跨越 08:00 这个切换点，会发生什么，就是模块 I 要回答的问题。

## 3. 切换时正在运行的实例如何处理（模块 I 的正面回答）

按 Pod 上的 `volcano.sh/preemptable` 语义分三类，越窗时命运完全不同：

| 实例类型 | 越窗时会发生什么 | 谁在做 |
|---|---|---|
| `preemptable: true`（可让位） | 被分批删除 → Job 重建 → 新窗口有容量就继续跑，凑不齐就 Pending 等下一个窗口 | `tdm.victimsFn` 报候选 + `shuffle` action 执行 |
| `preemptable: false`（不让位，本项目选型） | **不驱逐，Pod 跑完为止**；窗口外只是不再接受新 Pod | `victimsFn` 只挑 `Preemptable=true`，挑不到它 |
| 非 preemptable 的普通任务 | 从来上不了 revocable 节点（窗口内也拒），所以切窗不会误伤 | predicate 直接 `UnschedulableAndUnresolvable` |

下面把前两类分别走一遍时间线。

### 3.1 可让位实例：22:00 提交的 8 卡训练作业，跨到次日 08:00

作业 `minAvailable: 8`，夜间落在 az2（`gpu-infer-pool`，8 卡，`20:00-08:00` 借出）。到 08:00：

1. **08:00 整**，该 zone 的时间窗变成过期，`availableRevocableZone` 直接返回错误——注意这一步只是
   "关闸"，它不会自己动手删任何东西。
2. **挑 victim**：下一次调度 session 里，`victimsFn` 把该 zone 上所有 `Preemptable && Running` 的任务
   列出来，按 job 预算决定每轮删几个（有 `maxUnavailable` 用它，否则 `minAvailable`，都没有则每 job
   每轮 1 个），再用 `tdm.evict.period`（本项目 1m）节流。8 个 Pod 大约 8 轮、8 分钟清空。
   **分批的意义**就是给业务留出存 checkpoint、优雅退出的时间，不是一次性拔电。
3. **真正执行删除的是 `shuffle` action**（`ssn.VictimTasks()` → `ssn.Evict()` → `Pods.Delete`）。
   actions 里没有 `shuffle` 的话，第 2 步挑出来的 victim 没有任何人处理，Pod 会一直 Running、
   日志里一条驱逐记录都没有——这是配置只加一半的静默失效。
4. **Job 重建**：Pod 被删后由 batch/v1 Job controller 重新建 Pod（我们的作业是 `batch/Job` +
   `PodGroup`，不是 VolcanoJob）。Kueue 的 quota reservation 没释放，作业不需要重新准入。
5. **落到哪**：此时 az2 已关闸，az1（`gpu-train-pool`，08:00 起窗口打开）有 16 卡——8 卡 gang
   凑得齐，直接搬过去继续跑（占了 8 卡，不会因为节点有 16 卡就自动扩容，规模由 Job 的
   `parallelism/completions` 决定）；凑不齐就停在 Pending 等下一个窗口。
   实测事件原文（`gpu-node-03`，窗口设成 `06:00-07:00` 后越窗）：
   `0/3 nodes are unavailable: 1 current time beyond revocable zone testrz:06:00-07:00,`
   `2 node(s) didn't match Pod's node affinity/selector`
6. **窗口重开**：Pod 不需要人工干预，下一次调度就自动恢复 Running（实测 C 段）。

**这一步有个硬前提**：`backoffLimit` 不能是 0。驱逐是被删 Pod、Job controller 记一次失败，
`backoffLimit: 0` 会直接判 `BackoffLimitExceeded`，之后窗口再开也没有 Pod 回来——实测 delete 后
30 秒内就是 `BackoffLimitExceeded`。要保留"驱逐 + 自动恢复"，给 3（约 3 天）或 6（约一周，每天耗 1 次）。
`podFailurePolicy` 在这里救不了场，根因见 `docs/10` 第 15 条。

### 3.2 不让位实例：本项目选的是这条路

给作业加 `volcano.sh/preemptable: "false"`（`victimsFn` 的门槛只有 `task.Preemptable` 一个条件），
越窗时它根本不在候选池里：

- Pod **继续跑，跑完为止**，不消耗任何重试额度，也不会被判 Failed；
- 窗口外该节点对**新** Pod 依旧关闭（predicate 仍报 `current time beyond revocable zone`）；
- 卡不会提前归还：白天推理业务要等这批作业自己结束，这是这个选择的代价，不是 bug。

这不是"软让位"，准确的描述是**"跑完为止、不再进新活"**。适合长跑训练、不允许中途被打断的作业。

要知道的副作用：标了 `false` 之后，演示里"越窗 → 驱逐 → Pending → 窗口重开自动恢复"那条链
**不会出现**。要复现，得临时把注解去掉（或设回 `true`）。

### 3.3 设计约束：`minAvailable` 要按最小窗口容量来定

本项目两个窗口分别是 16 卡（az1，白天）和 8 卡（az2，夜间）。一个 `minAvailable: 16` 的 gang 在夜间
窗口永远凑不齐，只能在白天窗口跑；如果某作业的最小可运行集比所有窗口都大，那就是永远等不到。
**`minAvailable` ≤ 最小窗口容量**，是这套方案能不能全天候迁移的前提。

### 3.4 演示与验证脚本

- **控制台口径（推荐，页面可配）**：`GET/POST /api/tdm` + 页面「潮汐设置」按钮。窗口直接写进
  Volcano 调度器 ConfigMap（`tdm.revocable-zone.<zone>: "HH:MM-HH:MM"`），同时给匹配
  `network.class=tcp` 的节点打 `volcano.sh/revocable-zone=<zone>` 标签，再滚动重启调度器
  （配置不热加载，`restart:false` 时改完不生效）。提交任务时勾「是否支持潮汐调度=是」，
  后端只给 Pod 模板和 PodGroup 加 `volcano.sh/preemptable: "true"`，准入仍走 Kueue。
  实测（2026-12-17，`gpu-node-03`）：

  | 场景 | 调度器给出的拒绝原因 | 结论 |
  |---|---|---|
  | 窗口外（10:55，窗口 20:00-08:00）+ 潮汐 Pod | `1 current time beyond revocable zone tcp-night:20:00-08:00` | 白天确实不可用 |
  | 窗口内（10:00-23:00）+ 潮汐 Pod | 无，`Scheduled → gpu-node-03` | 窗口内只放潮汐负载 |
  | 窗口内 + 普通 Pod | `1 not allow to dispatch to revocable node` | 普通任务上不了分时节点 |

- `scripts/cleanup-demo.sh`：**演示前清场**。默认只体检（列作业/配额/孤儿对象/TDM 现状），
  `--yes` 才真删；`--keep aat1,aat2` 保留指定作业（连它们的 Pod 一起留着）；
  `--tdm 20:00-08:00` 顺带把潮汐窗口改回演示口径，`--tdm off` 关掉潮汐。
  注意它删的是 Job（终态，比控制台的「驱逐」更彻底）——控制台驱逐只把人停在「已驱逐」，
  作业对象仍在，演示时新会话一进来还是十几条历史状态，所以清场要走这个脚本。
- `scheduler-plugin/tdm/demo-tdm-real.sh`：**脚本口径**——只动 `network.class=tcp` 的节点
  （本集群就 `gpu-node-03` 一台），窗口 `20:00-08:00`（起始>结束，自动跨夜），
  表达「白天推理优先、晚上训练优先」：

  | 时段 | tcp 节点 | 谁在用 |
  |---|---|---|
  | 20:00–08:00 窗口内 | 可调度，但**只接受 `volcano.sh/preemptable: "true"` 的作业** | 夜间训练整组铺满 8 卡 |
  | 08:00–20:00 窗口外 | 对**所有**作业不可调度，上面跑着的 preemptable Pod 被分批驱逐 | 训练让位，推理走 az1 的 rdma 节点 |

  子命令 `setup / day / night / real / train / infer / status / restore`；`day`、`night` 是
  「演示加速」——把窗口临时改成已过期 / 含当前时刻，语义与真实 08:00、20:00 一致，讲完用 `real` 回口径。
  **只装 `tdm`、不装 `shuffle`；越窗驱逐由控制台自己执行**（`backend/tidewatch.go`）。
  原因是一条走不通的上游路径：tdm 的 `victimsFn` 只负责「报候选」，真正删 Pod 的只有
  `shuffle` action（v1.12.0 里 `ssn.VictimTasks()` 的唯一调用者）。缺 `shuffle` 时窗口外
  一个 Pod 都不会被驱逐（2026-12-17 在 gpu-node-03 上实测：4 个 preemptable Pod 越过
  11:20 窗口后一直 Running，直到 11:40 手动删作业才走）；补上 `shuffle` 后驱逐确实恢复，
  但每次驱逐都可能撞下面那个 panic，所以最终改成控制台侧驱逐。

**为什么不用 `shuffle`（源码 + 实测）**：TDM 的驱逐挂在 `ssn.AddVictimTasksFns` 上，这个扩展点
只被 `shuffle` action 消费，`preempt` / `reclaim` 都不调用它。把 `shuffle` 加回 `actions` 后，
2026-12-17 三次关闭窗口的试验里两次撞到：

```
panic: resource is not sufficient to do operation: <cpu 0.00, memory 0.00> sub <... pods 1.00>
  shuffle.Action.Execute → Session.Evict → NodeInfo.RemoveTask → Resource.Sub
```

即 cache 已因 Pod 删除事件扣过一次账，session 再扣一次就断言失败。调度器 CrashLoop 一轮
（约 30 秒调度停摆）后自愈、驱逐由新 session 补完。所以 `actions` 里明确不带 `shuffle`。

**控制台侧驱逐的口径**（`backend/tidewatch.go`）：

| 项 | 值 |
|---|---|
| 扫描周期 | 10 秒一轮 |
| 触发条件 | TDM 已启用、当前在窗口外、节点带 `volcano.sh/revocable-zone` |
| 驱逐对象 | 该节点上带 `volcano.sh/preemptable: "true"` 且 Running/Pending 的 Pod（系统组件与普通 Pod 不碰） |
| 批量 | 每轮最多 2 个，每个作业最多 1 个（避免整组被同时打散后反复重建） |
| 删除方式 | `Pods.Delete`，`gracePeriodSeconds=0` |
| 记账 | 操作记录里一条 `tdm-evict`，写明窗口、驱逐数量与 Pod 名 |

实测（2026-12-17，改成控制台驱逐后）：开窗 12:00-13:30 让 2 Pod × 1 卡落在 `gpu-node-03`，
把窗口改成已过期后首轮扫描（≤10 秒）即删 Pod，重建出来的 Pod 报
`current time beyond revocable zone az2:…` 停在 Pending；窗口重开后自动恢复 Running**，
且调度器 `restartCount` 全程为 0**。
- `scheduler-plugin/tdm/test-tdm.sh`：自包含 A→B→C（窗口内落地 / 越窗被驱逐并 Pending / 窗口重开
  自动恢复），窗口按当前 CST ±5 分钟自动算，退出时 trap 还原节点标签与调度器配置。
- `scripts/tdm.sh on|close|off`：`close` 把该 zone 的窗口临时改成"已过期"并重启调度器，几十秒内
  复现真实关闭；`on` 按当前钟点选一个处于窗口内的 zone 给节点打标。

**TDM 不做的事**（要说清楚，避免过度承诺）：

- 不管理"专属业务"本身，只负责把节点在 K8s 与外部业务之间搬来搬去；
- 它是**单向让位**：窗口外节点对整个 K8s 关闭，做不到"两类 K8s 作业在同一批卡上双向轮转"——
  要实现轮转只能像上面那样配两组窗口互补的节点，代价是切换期另一组整段闲置；
- 节点"归还"靠时间窗 + 驱逐，不存在真正的资源隔离（同一台机器上的进程仍可能相互影响），
  要彻底隔离得靠物理分区或 MIG/vGPU；
- 逐出的粒度是 Pod，不是 checkpoint。作业自己不做断点续跑，被驱逐后只能从头来过。

## 4. Kueue 与 Volcano 的角色划分

```
业务提交 batch/Job（label: kueue.x-k8s.io/queue-name=lq-dept-a, suspend: true）
        │
        ▼
 [准入层] Kueue controller：为 Job 创建 Workload，向 ClusterQueue cq-dept-a 申请 nvidia.com/gpu=8
        │   ├─ 配额够 → Workload.QuotaReserved=True、Admitted=True → 把 Job.suspend 改 false
        │   └─ 配额不够（且 cohort 里没有可借/可抢的额度）→ 一直挂着，Pod 根本不会被创建
        ▼
 [放置层] Job controller 创建 Pod（schedulerName=volcano，Pod 带 group-name 标签 + 注解）
        │        指向预先建好的 PodGroup（minMember / minResources / queue / priorityClassName）
        ▼
 Volcano：PodGroup 建好后做 gang 判定 + 节点打分（含 zoneaware）+ 队列比例（proportion）
        │   ├─ 能整组放下 → bind，Pod 变 Running
        │   └─ 放不下 → PodGroup Inqueue，Pod 全部 Pending
```

一句话分工：**Kueue 决定"能不能进来"，Volcano 决定"进来以后坐哪儿"**。
两者不共享状态：Kueue 看的是 `ClusterQueue.nominalQuota`（与 cohort 的可借额度），
Volcano 看的是节点空闲卡与 PodGroup 的 gang 条件。

**Pod 与 PodGroup 的会合点写两处、指向同一个对象**：标签 `scheduling.volcano.sh/group-name` 是 gang 插件读的那一个
（手写 YAML 时必须写它），注解 `scheduling.k8s.io/group-name` 是 Kueue / podgroup-controller 归组看的那一个。
只写注解时 Volcano 也能工作（它两个都认），但**只写注解、又没预建 PodGroup** 时，Volcano 会自己补一个
`podgroup-<uid>`，那时 `minMember` 是你没设过的值——这就是"gang 语义跑丢"的典型现场。

### 4.1 五件套最小样例（可直接 kubectl apply）

准入、落地、gang 三件事只需要 5 个对象。下面这份与 `deploy/kueue/30-demo-job.yaml` 同形
（换成自己的队列名即可），也与控制台提交路径一致：CQ **不写 `borrowingLimit`**，
PodGroup `minResources` **不写 GPU**，两条的原因见本节末尾注 1 / 注 3。

```yaml
# 1. ResourceFlavor：资源池标记（本项目用默认 flavor + fake-gpu）
apiVersion: kueue.x-k8s.io/v1beta2
kind: ResourceFlavor
metadata:
  name: gpu-flavor
---
# 2. ClusterQueue：准入配额池。GPU 8 卡，4 Pod × 2 卡刚好放得下一组
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: cq-dept-a
spec:
  namespaceSelector: {}          # 空 = 所有命名空间都能用
  cohortName: gpu-cohort         # 进同一 cohort 才谈得上跨队列借用
  resourceGroups:
    - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
      flavors:
        - name: gpu-flavor
          resources:
            - name: cpu
              nominalQuota: "32"
            - name: memory
              nominalQuota: 128Gi
            - name: nvidia.com/gpu
              nominalQuota: "8"
  queueingStrategy: BestEffortFIFO
  preemption:
    reclaimWithinCohort: Any               # 别人的份额必须能收回来，见 §5.1
    borrowWithinCohort:
      policy: LowerPriority                # 借出去时仍按优先级排队
---
# 3. LocalQueue：用户侧的队列入口（命名空间 + 名字 = 作业 label 里的 lq-dept-a）
apiVersion: kueue.x-k8s.io/v1beta2
kind: LocalQueue
metadata:
  name: lq-dept-a
  namespace: gpu-pool
spec:
  clusterQueue: cq-dept-a
---
# 4. PodGroup：Volcano gang 的核心，minMember=4 且 minResources 要与整组请求对得上
#    控制台路径会额外写 ownerReferences→宿主 Job；手工 apply 时靠下面的 label 归组也能跑。
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata:
  name: demo-gang-job
  namespace: gpu-pool
  labels:
    volcano.sh/job-name: demo-gang-job
spec:
  minMember: 4
  minResources:
    # 只写 cpu/memory，**不写 nvidia.com/gpu**：写 GPU 会触发 Volcano proportion 的额度判断，
    # 集群有卡也可能卡在 Inqueue（见 docs/10 第 4 条）。gang 的"整组能不能放下"由 Pod 请求决定。
    # 数值 = 4 个 Pod 的请求之和；演示负载很小，CPU/内存不是瓶颈，卡数才是。
    cpu: "400m"
    memory: 512Mi
  queue: dept-a
  priorityClassName: gpu-normal
---
# 5. Job：交给 Kueue 准入；Pod 指定 volcano 调度器，靠标签绑定上面的 PodGroup
apiVersion: batch/v1
kind: Job
metadata:
  name: demo-gang-job
  namespace: gpu-pool
  labels:
    kueue.x-k8s.io/queue-name: lq-dept-a     # 写明 LocalQueue 名字，Kueue 才管它
spec:
  suspend: true                              # 先挂起，配额到位 Kueue 才放开
  parallelism: 4
  completions: 4
  template:
    metadata:
      labels:
        scheduling.volcano.sh/group-name: demo-gang-job   # gang 插件靠这一行归组
      annotations:
        scheduling.k8s.io/group-name: demo-gang-job       # Kueue / podgroup-controller 归组
    spec:
      schedulerName: volcano                 # 交给 Volcano，才会触发 gang
      restartPolicy: Never
      containers:
        - name: worker
          image: busybox:1.36
          command: ["sh", "-c", "sleep 300"]
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
              nvidia.com/gpu: "2"
            limits:
              nvidia.com/gpu: "2"
```

三个容易踩的点，外加两条路径差异注：

- **`coveredResources` 必须覆盖 Pod 真正请求的全部资源**（cpu/memory 也要写），少写 memory 会得到
  `couldn't assign flavors to pod set main: resource memory unavailable in ClusterQueue`，作业永远进不来。
  配额按 GPU 线性折算（cpu = 配额×4、memory = 配额×16Gi）就够用，不必精算。
- **`suspend: true` 是准入开关**：Kueue 没准入时 Pod 一个都不会创建；如果没有它，Pod 会先被建出来再由 gang 卡住，
  那就退回"伪排队"了。
- **PodGroup 要先建**：Job 被准入后 Pod 立刻出现，此时若 PodGroup 不存在，Volcano 会补 `podgroup-<uid>`。
- **注 1（CQ）**：上面 CQ **没有 `borrowingLimit`**，这是现状（第四版决策，借入以集群上限为准）；
  早期样例里的 `borrowingLimit: <=nominal>` 已作废，照抄旧样例会让借入被硬顶、复现不出"dept-b 借 8 卡"。
- **注 3（PodGroup.minResources）**：样例与 `deploy/kueue/30-demo-job.yaml` 都**只写 cpu/memory**，
  不写 `nvidia.com/gpu`——Volcano 的 proportion 会把 `minResources` 里的 GPU 当成入队额度来判断，
  容易把作业挡在 `Inqueue`（见 `docs/10` 第 4 条）。早期清单里带 `nvidia.com/gpu: "8"` 的写法已改掉。

## 5. 模块 J 的三个问题（实测口径）

### Q1：Kueue 准入通过、Volcano 因 gang 无法满足时，Pod 会怎样？配额会被长期占用吗？

**Pod**：全部 Pending，`Workload` 保持 `Admitted`，Job 的 `spec.suspend` 已经是 `false`（Kueue 认为放行完毕）。
控制台上会看到"任务状态 Pending、原因 gang 无法满足"，而 Kueue 侧显示 ADMITTED —— 这个组合就是
"准入与放置分离"的直接证据。

**配额**：**会一直被占着**。Kueue 的语义是"我批准了，这块配额就记在你名下"，它不知道也不管 Pod 有没有
真的跑起来。只要 `Workload` 对象在，`ClusterQueue` 的 `nvidia.com/gpu` 就被扣着，其他 Workload 排不上。

实测方式（`bash scripts/demo.sh j` 之后）：
```bash
kubectl -n gpu-pool get workloads            # ADMITTED 列有值，PENDING 列时间在涨
kubectl -n gpu-pool get job kueue-infer-4p -o jsonpath='{.spec.suspend}'   # 0
kubectl -n gpu-pool get pods -l job-name=kueue-infer-4p                    # 4 个 Pending
```
缓解手段（三选一，按需）：
- 打开 Kueue 的 `waitForPodsReady`：这是**控制器级**配置（`kueue-system/kueue-manager-config` 的
  `waitForPodsReady` 段），不是队列级开关。v1beta2 里**没有 `enable` 字段**（写了会 strict decoding 失败、
  控制器 CrashLoopBackOff），只要这一段存在就是启用，必填只有 `timeout`（Go duration，如 `3m`；
  旧文档写成 `timeoutSeconds` 是错的，那个字段名不存在）。超时未就绪则 Workload 被驱逐并 requeue，
  配额回收、Job 重新排队；
- 让 Volcano 先把"能跑"的作业跑完（`preempt/reclaim` action），缩短占用时间；
- 业务侧把 `minAvailable` 设小（先起部分 Pod 跑起来），把大规模 gang 拆成多个小 gang。

**per-workload 的差异怎么设**：如果只想给某个作业单独的等待上限，用 workload 上的注解
`kueue.x-k8s.io/pods-ready-timeout`（而**不是**在队列上设）。集群侧再用
`waitForPodsReady.maxTimeoutOnWorkload` 给这个注解封顶——它同样在控制器配置里，是"注解最多能写多大"
的上限，不是队列参数。这一点早期文档写成了"给业务队列设 maxTimeoutOnWorkload"，已校正。

### Q2：配额被 Kueue 扣了但 Pod 没起来，会不会泄漏？如何回收？

**不会变成孤儿配额**，但要分清三种"没起来"：

| 场景 | Kueue 侧状态 | 配额 | 回收方式 |
|---|---|---|---|
| Pod Pending（gang 不满足/节点没卡） | Workload Admitted | 被占用 | 删作业 / `waitForPodsReady` 超时驱逐 / 手工 `kubectl delete workload` |
| Job 被删、Workload 还在 | Workload 由 ownerReference 关联 | 短暂占用 | Kueue 的 GC + finalizer 会清理（`kueue.x-k8s.io/resource-in-use` finalizer 移除后释放） |
| ClusterQueue 被停用（`stopPolicy: HoldAndDrain`） | Workload 被驱逐 | 释放 | 队列恢复后重新准入 |

**真正的泄漏风险**不在 Kueue 内部（它用 finalizer 保证"配额与 Workload 生命周期绑定"），而在**外部**：
如果业务直接删了 Pod 而没删 Job，或 Job 的 controller 挂了导致 Workload 无人推进，配额就会一直挂着。
工程上的做法：
1. 监控 `ClusterQueue` 的 `status.flavorsReservation` 与 `kueue_pending_workloads` 类指标，配额长期
   100% 占用但 Running Pod 为 0 就是泄漏信号；
2. 在控制器配置里开 `waitForPodsReady`（集群级，`timeout` 如 10m），需要按作业区分时用 workload 注解
   `kueue.x-k8s.io/pods-ready-timeout`，由 `maxTimeoutOnWorkload` 封顶——把"准入后长期起不来"变成
   可自动回收的事件；
3. 把"删除作业"统一走控制台/平台 API（本项目控制台的 evict 就是删 Pod 让 controller 重建，
   不会绕过 Kueue 的账）。

### Q3：两边都有队列概念，命名与优先级冲突怎么处理？

**命名**：两套对象分属不同 CRD，天然不冲突，但**同名会让人误判**，所以本项目约定前缀：

| 层 | 对象 | 命名 | 归属 |
|---|---|---|---|
| 准入 | `ClusterQueue` / `LocalQueue` | `cq-dept-a` / `lq-dept-a`（`cq-<queue>` / `lq-<queue>`） | Kueue |
| 放置 | `Queue`（`scheduling.volcano.sh/v1beta1`） | 影子对象 `dept-a/b/c/d`，**只提供 weight**，`reclaimable` 恒为 `false`；Volcano 自带的 `default`/`root` 不参与业务 | Volcano |

> **回收只在准入层做。** 跨队列回收由 Kueue 的 `reclaimWithinCohort: Any` 承担，以整组 Workload 为单位
> 驱逐；Volcano 侧的 `Queue.spec.reclaimable` 固定 `false`，否则它的 reclaim 插件会按 Pod 抢人，
> 把 `minMember=N` 的 gang 作业拆成半组、`backoffLimit: 0` 时直接 Failed（事故复盘见
> `10-recent-pitfalls.md` 的「at12 为什么 Failed」）。注意两处同名但语义不同：
> Volcano 的 `reclaimable` 是“落地层是否允许被抢”，Kueue 的 cohort 归属在 `ClusterQueue.cohortName`。

映射关系是很直白的一一对应：作业上写 `kueue.x-k8s.io/queue-name=lq-dept-a` 进 Kueue，
PodGroup 上写 `spec.queue=dept-a` 进 Volcano；两者由控制台在提交时一起写入，所以不存在"同名撞上"的猜测。
**一个部门队列 = 一个 LocalQueue + 一个 ClusterQueue（队列本体）+ 一个 Volcano Queue（影子对象）**，
三者的名字都由 `lq-<queue>` / `cq-<queue>` / `<queue>` 三条固定规则生成，集群侧 `kubectl get lq,cq,queue` 能一眼对账。

队列的**页面口径只认 ClusterQueue**：名称与部门取 CQ 注解 `console.queue` / `console.department`，
配额取 `spec.resourceGroups[].flavors[].resources[].nominalQuota`，已用取 `status.flavorsUsage`，
借入取 `status.flavorsUsage[].resources[].borrowed`，冻结取 `spec.stopPolicy=Hold`。
Volcano 影子队列不设 `capability`，也**不参与**上述任何读数；它缺失时调度器只会打一行
`The Queue <dept-a> of Job <...> does not exist, ignore it.` 然后照常落地，控制台会报一条「缺影子对象」告警。
反过来，只有 Volcano Queue 而没有 CQ 的孤儿队列不进队列列表，也会单独告警。

**优先级**：这是真正会打架的地方。两套系统各有一套：

| 概念 | Kueue | Volcano | 冲突表现 |
|---|---|---|---|
| 数值优先级 | `Workload.spec.priority`（来自 `WorkloadPriorityClass`，没设时继承 Pod 的 `priorityClassName`；**可变**，是抢占开关） | `PodGroup.spec.priorityClassName`（Volcano 的 gang 排序；PodGroup **没有** `spec.priority` 数值字段）、`Queue.spec.weight` | 同一作业在两套排序里位置不同，导致"Kueue 先放行、Volcano 一直不排" |
| 抢占 | 配额不足时抢占同 ClusterQueue/cohort 内的 Workload | `preempt` action 抢占节点上的 Pod | 双重抢占，受害者被踢两次 |

处理原则（本项目采用）：

1. **单一优先级源**：只让 Pod 的 `priorityClassName` 成为唯一输入。Kueue 在没有 `WorkloadPriorityClass`
   时会自动继承 Pod 优先级，Volcano 读同一个字段 —— 两边天然一致，不需要维护两份数字。
2. **队列权重只在一处配**：公平性交给 Kueue 的 cohort（或 Volcano 的 `weight`），**不要两边都配**，
   否则同一份"公平"被算两遍。
3. **抢占只在一处裁决**：本项目给每个 ClusterQueue 开了 `preemption.withinClusterQueue=LowerPriority`
   （队列内部仍按优先级挤人）、`reclaimWithinCohort=Any`（跨队列回收不看优先级）、
   `borrowWithinCohort.policy=LowerPriority`——**准入侧的
   抢占由 Kueue 判**（确定该不该把额度从别的 Workload 手里要回来）；Volcano 侧不再额外开 `preempt` 去抢
   同队列同优先级的 Pod（v1.12 的 `preempt` 没有优先级资格门槛，实测会同优先级互抢，把 4 跑 4 卡的作业拖死）。
   借入侧**不设 `borrowingLimit`**（第三版曾设过、已删），见 §5.1。
   换言之：**"谁该让出配额"由 Kueue 决定，"让出后 Pod 落哪张卡"由 Volcano 决定**。
4. **冲突可观测**：控制台把 `Workload.Priority` 与 `PodGroup.priority` 并列展示，两者不一致时直接标红——
   这类不一致是配置错误，不应该被"平均"掉。

### 5.1 跨队列回收演进：`LowerPriority` → `Any` → `Any` + `borrowingLimit` → **删掉 `borrowingLimit`**（四版都上过机）

现场（2026-12-15）：dept-a 借满 `24/24`（`borrowed=16`），dept-b 自己 `nominalQuota=4` 且用量 0，
作业 `trrain-test-b`（priority 0、4 卡）却一直
`WaitingForQuota: insufficient unused quota ... 4 more needed`，排了 12766 秒。

原因是准入的可用量按 **cohort 路径取最小值**，不是只看本队列：

```
available(cq-dept-b) = min(nominal 4 − used 0, cohort 24 − cohortUsed 24) = 0
```

`nominalQuota` 是"份额"，不是预留的卡。dept-a 当时没设 `borrowingLimit`（不限），把整个 cohort 借空了
（后来短暂设过 = 8，第四版又删掉，见本节末尾）。

`LowerPriority` 的回收需要**严格更低优先级**的受害者：抢方 priority=0，dept-a 在跑的是 0/0/1/2，
没有更低的 → 回收永不成立，日志里只有 `WaitingForQuota`。这是规则的**正确表现**，不是 bug：
在"按优先级回收"的语义下，一个最低优先级的作业本来就不该挤掉同优先级的人。

后来把 4 个 CQ 都改成 `Any` 做过一轮实测，确认机制可用、也确认了代价：

```
job-trrain-test-2 (dept-a, 8 卡) → Stopped / WaitingForQuota   ← 被回收
job-trrain-test-b (dept-b, 4 卡) → QuotaReserved → Admitted，4 Pod Running
cq-dept-a GPU 24→16 borrowed 16→8；cq-dept-b GPU 0→4
日志：Preempted ... due to reclamation within the cohort;
      preemptor path: /gpu-cohort/cq-dept-b; preemptee path: /gpu-cohort/cq-dept-a
```

**代价（实测出现，非理论担忧）**：`trrain-test-b` 跑完 120 秒、作业收尾后，`trrain-test-2` 立刻又把 4 张
借回去，`cq-dept-a` 回到 24/16。同优先级会**互相来回挤**——两个部门都提交作业时，谁后到谁赢，谁跑完
谁被挤回去，长期驻留任务会被反复重启。`Any` 关掉的是"优先级门槛"这一层语义，而这一层恰恰是 Kueue
准入模型里最该保住的东西。

**第三版决定（⚠️ 已被本节末尾的第四版取代，仅作演进记录）：`Any` + `borrowingLimit` 一起用**。单独哪个都不够：

| 只用 `LowerPriority` | 只用 `Any` |
|---|---|
| 同优先级永远回收不到（`trrain-test-b` 排 12766 秒） | 同优先级来回互挤（24/16 之间横跳） |

配上 `borrowingLimit` 之后两个毛病同时消失：回收照样能发生（`Any`），但**借入有上限**（`borrowingLimit`），
没有任何队列能把 cohort 借空，也就不会被无限度地抢回去。

| 想要的效果 | 工具 | **第三版**取值（现状见第四版） |
|---|---|---|
| 别人的份额必须能要回来 | `reclaimWithinCohort: Any` | 四个 CQ 全开（不看优先级） |
| 不让一个队列借空 cohort | `borrowingLimit`（按资源设） | = 各自的 `nominalQuota`，即**上限 = 2 × 配额**：gpu `a8 / b4 / c8 / d4`，cpu `32/16/32/16`，memory `128Gi/64Gi/128Gi/64Gi` |
| 队列内部挤人 | `withinClusterQueue: LowerPriority` | 保留（同队列里高优先级仍能挤低优先级） |
| 显式提升优先级 | `Workload.spec.priority`（置顶 = max+1） | 保留 |

上机验证（2026-12-15，dept-a 当时借满 24）：

```
patch 四个 CQ：reclaimWithinCohort=Any + 每个 resource 加 borrowingLimit
kubectl get cq → a 8+limit 8 / b 4+limit 4 / c 8+limit 8 / d 4+limit 4，reclaim=Any

① 借入上限在拦：提交 dept-a 8 卡（limit-probe-a）
   → WaitingForQuota: insufficient unused quota ... 8 more needed，clusterQueue=<none>
   （a 已占 24，超过了 8+8=16 的上限，自己都进不来）

② 回收照常成立：提交 dept-b 4 卡（limit-probe-b）
   → QuotaReserved / clusterQueue=cq-dept-b，4 个 Pod 起来
   cq-dept-a GPU 24→16 borrowed 16→8；cq-dept-b GPU 0→4
```

**代价要说清**：`borrowingLimit` 是硬顶，**队列自己的容量也被它限死**。上例中 dept-a 到 16 就是天花板，
它自己的 8 卡作业 `trrain-test-2` 会一直 `WaitingForQuota`——即使集群还有 8 张空闲卡，因为这 8 张是
b/c/d 的份额。这正是"`nominalQuota` 是保障不是预留"的另一面：要么留份额给别的部门，要么接受自己的
作业排队。想更保守就把 `borrowingLimit` 调小（例如 dept-a 只给 4，永远留 8 张给 b/d）。

`borrowingLimit` **不追溯**：已经准入超限的用量不会因为它被踢出去，只拦新作业。上线时 dept-a 的
24/16 是靠作业自然结束（或人工驱逐）收敛回 16/8 的。

**第四版（最终）：去掉 `borrowingLimit`，借入以集群上限为准**。用户决策原话是"队列的借用上限去除，
以集群上限为准"。理由就是上面那句代价：硬顶会把队列自己的容量也限死，出现"集群明明有空卡、
自己的作业却 Pending"这种反直觉现象。

做法（2026-12-15 上机）：

```
四个 CQ 的每个 resource 都 remove borrowingLimit（json patch / replace，逐条删，
整份 apply 会退回旧值——见 §7 的坑），其余不动：
reclaimWithinCohort=Any · borrowWithinCohort.policy=LowerPriority · withinClusterQueue=LowerPriority
```

实测（删完 12 秒后）：

```
cq-dept-a GPU total=24 borrowed=16   ← 一个队列吃满整个 cohort
trrain-test-2 (dept-a 8 卡) 从 WaitingForQuota → QuotaReserved → Admitted → PodsReady
  （期间 preempt 掉了同队列里优先级更低的作业，reason: prioritization in the ClusterQueue）
cq-dept-b / c / d 用量 0
```

| 现在的能力 | 具体表现 |
|---|---|
| 借入上限 | **没有 per-queue 上限**，能占到整个 cohort 的总量（= 集群 24 卡） |
| 份额保障 | 仍由 `reclaimWithinCohort=Any` 兜底：出借方一要，借入方必被回收（实测可回收） |
| 已知代价 | 一个队列能把集群借空，别人的任务只能靠抢占拿回来（表现为"跑一半被抢"） |

要压住"独占 + 反复横跳"，只能二选一：把 `borrowingLimit` 加回来（锁振幅、但会锁住自己），
或者按部门给优先级分层（让 reclaim 有明确受害者）。当前选的是"不封顶"，意味着演示时可能出现
dept-a 独占 24 卡的画面——那是配置的必然结果，不是调度器故障。

控制台文案同步：`quotaHeadroom()` 在 `borrowingLimit` 为空时不再说"借入打满"，改说
"借入不设 per-queue 上限，上限是整个 cohort 的配额总和"，到 nominal 用满时提示"超出部分全靠借、
随时可能被 reclaim 回去"。

**第五版（2026-12-16）：`Any` 曾经被控制台改配额悄悄降级回 `LowerPriority`**。`cq-dept-c`
的 live 值一度是 `LowerPriority`（a/b/d 都是 `Any`），导致 dept-c 的 4 卡任务永久 `WaitingForQuota`。
根因是 `ensureClusterQueue` 在改配额时把 `spec.preemption` 整块 merge patch 覆盖，而里面
`reclaimWithinCohort` 写死成 `LowerPriority`；同时集群里所有作业 `priority=0`，平级抢不动，
于是一次回收都没发生。修法与验证见 `docs/10`。

修完之后的两条操作约定：

- **改配额后必须核对**：`kubectl get clusterqueue cq-<queue> -o jsonpath='{.spec.preemption.reclaimWithinCohort}'`
  期望 `Any`。控制台建队列与改配额现在共用 `clusterQueuePreemption()`，单测
  `TestQueueWritesReclaimAny` 钉住 patch body；
- **回收粒度是整组**：Kueue 只按 Workload 回收，出借方的一个 8 卡作业会被整组 suspend，
  不会只收它多占的 4 张。演示时看到"一个作业整块消失、又一个作业整块起来"是正常现象。

实测（2026-12-16 21:58，dept-c 提交 4 卡 `ct1`）：

```
bt1 (dept-b, 8 卡，借了 4 张) → 被整组驱逐，Job Suspended / PodGroup Inqueue
ct1 (dept-c, 4 卡)            → QuotaReserved → Admitted → 落到 gpu-node-03，4 Pod Running
事件：bt1 被队列 dept-c 抢占（cohort 内回收）：回收 8 张卡
      ct1 绑定至 gpu-node-03，占用 4 张卡
      ct1 卡位落定：gpu-node-03 卡位 #1、#3-#4、#7，占用 4 张卡
```

## 6. 队列冻结只拦准入，不拦提交

"冻结一个队列"在 Kueue 里就是 `ClusterQueue.spec.stopPolicy=Hold`，它的语义是**停止发放配额**，
不是"禁止提交作业"。两层必须分开看：

| 动作 | 冻结时 | 由谁决定 |
|---|---|---|
| 提交作业（创建 batch Job + PodGroup） | ✅ 允许，接口返回 200 | 控制台只校验"队列存在 / LocalQueue 存在" |
| 准入（扣配额、resume Job、创建 Pod） | ❌ 不发生 | Kueue（`Hold` 直接不给配额） |
| 解冻 | 排队中的作业自动按 `BestEffortFIFO` 依次放行 | Kueue |

实测（Kueue v0.21.1，本集群 `cq-dept-b` 打成 `Hold`）：
Job 创建成功并保持 `Suspended`，Workload 立刻生成，`QuotaReserved` 条件停在
`reason=Suspended`、`message="ClusterQueue cq-dept-b is inactive"`，Pod 数为 0；
改回 `stopPolicy=None` 后 3 秒内 `Admitted=True`、Pod 创建、作业 Running。
所以控制台早期在提交入口 409 拒绝的做法已删除（那句"Volcano 的 admission webhook 会直接拒绝"也不成立）。

**怎么区分"冻结"和"配额不够"**：只看 Workload 上 `QuotaReserved` 条件的 `reason`，二者互斥：

| `QuotaReserved.reason` | 含义 | 页面结论 |
|---|---|---|
| `Suspended` | 队列被停用（`Active=False`，`Can't admit new workloads: is stopped.`） | 队列冻结：作业已创建、等解冻 |
| `WaitingForQuota` | 配额不够（原文写明缺几张卡、卡在哪个 flavor） | 配额不足：等配额释放/回收 |
| `QuotaReserved`（True） | 已拿到配额 | 已准入，接下来是 Volcano 落地 |

这个 reason 是 Kueue 自己的结论，比"用已用数减配额去估"可靠，也是唯一能把
"该去解冻"和"该去加配额"分开的字段。控制台的「任务详情」把这句原文原样作为证据展示。

一个容易踩的坑：作业冻结期间 PodGroup 的 `phase` 照样是 `Inqueue`（Volcano 的 enqueue 控制器不看 Kueue），
此时一个 Pod 都没有。**不能拿 PodGroup 的 `Inqueue` 当"已入队/可调度"的证据**。
## 7. 置顶到底改哪一层（实测纠正）

「置顶」按钮以前只 patch `PodGroup.spec.priority`，页面和集群都没反应。逐层查下来是三件事：

| 误以为的落点 | 实际情况 |
|---|---|
| `PodGroup.spec.priority` | **这个字段不存在**。PodGroup 的 spec 只有 `minMember / minResources / minTaskMember / networkTopology / priorityClassName / queue`；往里写只得到 `Warning: unknown field "spec.priority"`，读回永远是空 |
| `Job.spec.template.spec.priorityClassName` | **不可变**。`batch/v1` 的 `spec.template` 被服务端锁死，patch 直接回 `field is immutable`，而且它只影响"以后新建的 Pod/Workload" |
| `Workload.spec.priority` | ✅ **真正生效的那一层**。可 patch，改完同一轮准入就按新优先级比；提高排队作业的优先级会立刻触发 `withinClusterQueue=LowerPriority` 抢占 |

所以现在的实现分两种入口：

- **「置顶」按钮**：只写 `Workload.spec.priority`，值 = **全集群所有任务里最大的优先级 + 1**（实时读，不用 2 秒快照）。
  不是写死的 100000——固定一个大数，第二次置顶就没法表示"A 先置顶、B 后来居上"，而且一次置顶就把后面全压死。
  实测连点两次：`0 + 1 = 1`，再点 `1 + 1 = 2`。
  PodGroup 这一层**故意不动**：PodGroup 只认 `priorityClassName`，而 `PriorityClass.value` 是**不可变**的
  （`value: Forbidden: may not be changed in an update`），没法用一个 class 承载会变的数字；
  每次置顶新建 `gpu-top-N` 又会攒一堆垃圾 class。准入本来就是 Kueue 说了算，这层不参与。
- **指定档位**（`priorityClass=gpu-high/low/normal`）：沿用 `PriorityClass` 的值，同时写 `Workload.spec.priority`
  与 `PodGroup.spec.priorityClassName`（让 Volcano 的 gang 排序也一致）。

置顶的副作用要说在前面：实测把 8 卡作业的 Workload 优先级从 0 提到 1000 之后，
Kueue 在十几秒内就把同队列里 8 卡、优先级 0 的作业驱逐了（Pod Terminating → Job 回到 Suspended），
新作业拿到 8 卡开跑。**这是真实抢占，不是动画**。

配套改了一条：**提交作业不再默认 `gpu-normal`**。原先默认 500，接上 Kueue 后语义变成
"新作业优先级 500 > 老作业 0"，于是每提交一个作业就会把已在跑的作业抢掉。
现在不指定就是不带 `priorityClassName`（Workload 优先级 0），回到纯 FIFO：新建的排后面。
要插队就显式传 `priorityClass`，或者事后再点置顶。

### 手动驱逐 = 退出调度，不是「挂起一次」

页面上的「驱逐」做两件事：`Job.spec.suspend=true` + 删 Pod，并把对应 Workload 置 `spec.active=false`。
只做前者不够——Kueue 会给 Workload 打 `Requeued=True`，配额一空就把它重新准入，看起来像「驱逐被撤销」。
被驱逐的作业在列表里显示「已驱逐」，动作列换成「恢复」（`POST /api/jobs/{ns}/{name}/resume`），
恢复后回到准入队列尾部，不保留原卡位。
