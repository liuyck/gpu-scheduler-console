# 02 · 原型诊断：哪些数字在真实系统里根本不可能出现

原型的示意数据不是"随便填的"，它埋了几处**语义级错误**。这一节逐条对账：原型怎么写的、真实系统里是什么、
控制台最后怎么表达。判定依据是 Volcano `v1.12.0` 源码（`pkg/scheduler/plugins/proportion`、`gang`、
`api/job_info.go`）与 K8s 的节点资源语义。

## 1. 一眼看出的硬矛盾

| # | 原型断言 | 真实系统 | 后果 |
|---|---|---|---|
| 1 | `dept-a cap=8, used=10, borrow=2` | 借用这件事真实存在，但归属换了层：超额**准入**由 Kueue 的 cohort 判（`borrowWithinCohort`），Volcano 的 `capability` 只是本队列的落地上限。集群里能构造出 `used > cap`（从 cohort 借来的卡记在本队列名下） | 状态本身合理，口径必须写清：`borrow = max(used - cap, 0)`，多出来的那一段画斜纹；不能说"不可能存在" |
| 2 | `dept-d used=2, lend=2`，同时 dept-a `borrow=2` | Volcano **没有 lend/borrow 字段**，只有 `allocated` 和 `deserved`。"借出"是 deserved 层面的概念：deserved 大于 allocated 的部分代表"我本该有但没用"，不是某个具体对象被谁拿走了 | "借出 2 张"没法直接读出来，只能按 `deserved - allocated` 推导，且必须标注为推导值 |
| 3 | 三台节点 used 合计 18 张，KPI 18/24=75% | 节点槽位与 KPI 自洽（5+5+8=18） | 但 `dept-a used=10` 与 `dept-b 4 + dept-c 2 + dept-d 2` 相加也是 18 —— 与"dept-d 借出 2 张"重复计数：借出的卡既算在借方 used，又被算进自己 used。真实账本里一张卡**只能算一次** |
| 4 | `nightly-train` 被 `train-multimodal` 抢占，而后者状态是 Pending（配额不足） | 抢占的先决条件是抢占者**已经被 enqueue 且能拿到资源**；一个卡在队列 capability 上的作业连 session 都进不去，不可能驱逐任何 Pod | "Pending 作业抢占别人"这个事件是假的 |

## 2. 状态机里不存在的两个槽位

原型节点卡位有四种状态：`used / reserved / free / fault`。真实语义（只剩 `used / free`）：

- **`reserved`（gang 待满足的预留位）不存在**。Volcano 的 gang 判定发生在 **job 级**：`minMember` 不满足时，
  该 job 的所有 Pod 都停在 `Pending`，**一个节点上都不会留下"占坑"痕迹**。节点视角看到的是"这些卡还是 free"。
  控制台因此只画 `used / free` 两态，并在任务详情里给出 `minMember / 已绑定 Pod 数` 来表达 gang 进度。
- **`fault`（单卡故障）已不再画**。K8s 只知道节点 `Ready/NotReady`，单张加速卡故障要靠 GPU 健康检查插件
  上报自定义资源或 node condition；控制台曾用旁路注解 `gpu-pool.fake/unhealthy` 模拟，但假 device plugin
  从没真报 `Unhealthy`（调度照常分 Pod），红格既不反映事实、又让「已分配 N/8」漏数（8 张卡只显示 5 个卡位），
  2026-12-16 起整体删除，卡位只表示"被占/空闲"。
- 卡位序号**不再是虚构的**：kubelet 的 PodResources API 会如实返回"这个 Pod 拿到哪几个 deviceID"，
  `fake-gpu` DaemonSet 每 5s 把结果写进节点注解 `gpu-pool.fake/alloc`，控制台按 deviceID 落位，
  因此卡位可能不连续（真实集群本来就不保证从 #1 开始）。注解缺失时才退回"按请求数顺序填充"。

## 3. 事件文案里的技术错误

原型事件：

> ocr-batch-01 gang 无法满足，集群仅剩 5 张空闲卡，且分散在 gpu-node-01(1) 与 gpu-node-02(2)，无法凑出
> minMember=3 且资源连续的分组

三处问题：

1. 算术不成立：`1 + 2 = 3`，不是 5（而且节点 01 的 free 是 2、02 是 2，也不是 1 和 2）；
2. "资源连续"不是 Volcano 的概念。gang 只要求 `minMember` 个 Pod **各自能放到某个节点**，不要求
   卡在物理上连续（那是 NUMA/拓扑感知调度，属于 `numa-aware` 插件的能力）；
3. 真正失败的判据是 `minMember` 与"每台节点能放下的 Pod 数"：本项目 E 段就是构造"空闲 2 卡、要 4 个 Pod"，
   让 4 个 Pod 全部 Pending，并用 `PodGroup.status.conditions` 的真实 message 作为证据。

## 4. 原型字段与后端字段的对账

| 原型字段 | 问题 | 后端对应 |
|---|---|---|
| `JOBS[].gpu` | 语义混用：`train-llm-01 gpu:8 pods:1` 是"每 Pod 8 卡"，`ft-0918 gpu:4 pods:4` 是"总 4 卡" | 拆成 `gpuPerPod` + `gpuRequired (= minMember × gpuPerPod)`，界面同时展示 |
| `JOBS[].min` | 只有数字，没有对应实体 | 映射到 `PodGroup.spec.minMember`（真实对象），详情页可直接 `kubectl get podgroup` 核对 |
| `JOBS[].min / pods`（列表第 4 列） | 原型画的是 `min / pods`，两个都是提交时的配置值，整页永远是 `8 / 8`、`4 / 4`，**不回答 gang 有没有满足** | 换成 `running` 与 `minMember` 比：`已满足 4/4` / `未满足 0/8`；已结束的作业显示 `已结束（末次 N/M）`，因为 Pod 早退了，running 必然是 0。后端 `webJob` 为此补了 `running` 字段 |
| `QUEUES[].state` | 只有"正常" | 映射到队列 `status.state ∈ {Open, Closed}`（v1.12 起 `spec.state` 已从 CRD 移除），冻结时前端整条变灰并标注"冻结中" |
| `QUEUES[].queued` | 手填数字 | 由快照统计：`State ∈ {Pending, Preempted}` 的作业数（含 Kueue 里 `suspend` 的 batch Job），整组需求求和进 `queuedGpu` |
| `QUEUES[].borrow/lend` | 假设存在该字段 | 按 `allocated` 与 `capability` 推导，标「推导」；**只有超过配额上限才算借用**（真集群实测，见 `docs/06`） |
| `EVENTS[].t` | 固定字符串时间 | 真实时间戳（快照 diff / 原生 Event / console-action 三源合并） |
| `NODES[].model` | "Ascend 910B 64G" 写在数据里 | 从节点 label `node.kubernetes.io/instance-type` 取，取不到就显示 `-`（假卡环境里我们打了 `gpu-node-8x`） |

## 5. 原型提的问题：capability 之和大于集群总卡数会怎样

原型在队列详情里留了一个问题："若把 capability 配成大于集群总卡数会发生什么？"

回答（也是本项目的取舍依据）：

1. **不会报错、不会崩**。Volcano 的 proportion 只做"能不能再给"的判断，不做全局可行性校验，所以配置
   能 apply 成功，`kubectl get queue` 一切正常。
2. **许诺过热**：每个队列都以为自己能到 8 卡，实际总容量 24 卡。结果是"先到先得"——先提交的队列把卡占满，
   后提交的队列虽然 `allocated < capability`，却因为**集群没有空闲卡**而长时间 Pending。
3. **诊断会误导人**：这时如果只看队列，会得出"配额还有余量，为什么排不上"的困惑；真正的瓶颈是集群容量。
   本项目的排队原因分类器**把"capability 未满但集群无空闲卡"归入 `gang`**（判定条件就是"整组需求 > 集群
   空闲"），不单独立类、也不混进"配额不足"。不单独立类的理由：这个状态的处置动作和 gang 完全一样
   （等卡，不是等配额），单列只会让状态机多一个语义重叠的分支；要让用户看出差别，靠 `evidence`
   里的「集群空闲 N 张 / 整组需要 M 张」这行字，而不是再加一个 code。
4. 本项目不设第二层保底（`spec.guarantee`）：配额就是 Kueue `nominalQuota` 一个数字（Volcano `Queue`
   **不写 `capability`**，只留 `weight` / `reclaimable`，避免它比准入更早把作业挡死）。四个部门 8/4/6/4，
   `Σnominal = 22`，集群 24 卡，**留 2 卡应急余量**——所以"我 4 张配额却排不上队"这件事，两头都说得清：
   回收侧 `reclaimWithinCohort=Any`（份额要得回来，不看优先级），借入侧**不设 `borrowingLimit`**
   （第四版决策：以集群上限为准，有空闲就借，不做人均硬顶；副作用是一个部门理论上能借满整个 cohort，
   但别人一要就按 `Any` 收得回）。只用 `Any` 会同优先级来回互挤（实测过），只用
   `LowerPriority` 会同优先级永远收不回来（实测排 12766 秒），组合效果见 `docs/04` §5.1。
   `reclaimable: true` 只影响 Volcano 落地侧的抢占，管不到准入。
   硬要再叠一层保底，只会多出"配额 4 保底 2 到底能跑几个"这类问题。

## 6. 原型元素 × 实现对照（页面级，评审可逐行打勾）

§4 只对了字段。原型真正要交的是"5 个页面 + 每页的追问"，所以这张表按**控件**列，而不是按字段列。

页面就是原型的 `index.html` 本身：**结构、布局、配色、注释一律没动**，改动只有两处——`<title>` 去掉"· 原型"
（线上这个页面就是控制台，标题挂"原型"会被读成数据也是示意），以及在原型脚本之后加一行
`<script src="/live.js"></script>`。数据由 `web/live.js` 灌进原型的 `var NODES/QUEUES/JOBS/EVENTS`
再调原型自己的 `render*` 重画，所以下表里"实现位置"分两类：**后端字段翻译**（`backend/webapi.go`）
与**运行时接管**（`backend/web/live.js`，只填数据、接按钮，不改 markup）。

| 原型元素 | 原型要求 | 实现位置 | 数据来源 | 证据 / 备注 |
| --- | --- | --- | --- | --- |
| 顶栏 scheduler chip + 快照时间 | 显示调度器与数据新鲜度 | `live.js` 写 `.top-right .chip`（原型无 id，按位置取） | `/api/web` `scheduler` / `snapshotAt` / `warnings` | 3s 刷新；有告警时 chip 上追加「告警 N」，点开是告警原文 |
| 总览 KPI「总加速卡 / 已分配 / 排队中 / 跨队列借用中」 | 4 个真实数字 | `live.js` 按第 N 张 KPI 卡定位（原型只有后三张有 id） | `kpi` 对象 | 数字与脚注都换成真实口径：节点数/单节点卡数、利用率、合计等待卡数、可借出余量 |
| 队列占用条 | 配额内实心、借用画斜纹 | `renderBars()`（原型原函数，未改） | `queues[].used/cap/borrow` | `01` §4；`borrow = max(0, used − cap)`，**只有超配额才算借用**；满刻度沿用原型写死的 12 张 |
| 队列页「配额关系」code-box | 讲清 capability 与借用的流向 | `live.js` `paintQuotaFlow()` 重写文本 | 当前各队列 cap/used/borrow + Σcapability | 原型这段是示意流水（`dept-a used=10`），不换就是全页唯一的假数 |
| 总览 KPI「排队中（等待 N 张卡）」 | 等待卡数 = 未运行作业的整组需求 | `kpi.queuedGpu` | 各作业 `minMember × gpuPerPod` 求和（不含已运行部分） | `01` §4/§5 |
| 队列页 可借出 / 借入 两列 | 区分方向 | `queues[].lend / borrow`；表头「借出」→「可借出」 | `lend = max(0, cap − used)`；`borrow = max(0, used − cap)` | `01` §4；Volcano 不记录"谁借给谁"，只能给余量，所以表头必须改词 |
| 队列页 改配额 / 新建队列 | 内联编辑 | `live.js` 接管原型按钮 → `POST /api/queues/{name}/capability`、`POST /api/queues` | 直写 Queue CR | `07` P2-1；实机建过 `dept-e` 再删掉 |
| 队列页 冻结 / 解冻 | 一键切换 | `live.js` 接管 → `POST /api/queues/{name}/state` | `status.state ∈ {Open, Closed, Closing}` | `07` P0-4（非法值现在 400） |
| 任务页 任务详情（原型按钮原写「排队原因」） | 可下钻到证据 | `live.js` 覆写 `showJob()` 并把按钮文案改成「任务详情」，复用原型 `openModal` 与 `.kv/.reason-box/.code-box` 样式 | `reason.go` 8 类 + 每类 `evidence` | `01` §5；弹窗给出状态、证据列表与可直接复制的 kubectl 命令 |
| 任务页 置顶 / 驱逐 | 真写 API | `live.js` 接管 → `/priority`、`/evict` | patch PodGroup + 删 Pod | `03` G 段（含一次真实抢占）；置顶后弹回缺口/可抢占/可回收卡数 |
| 任务页 状态筛选 | 全部状态可筛 | `live.js` 按真实数据补齐 `#fState` 选项 | Running/Pending/Preempted/Completed/Failed/Aborted | 原型只写死前三种（`01` §6.3） |
| 节点页 卡位图例 | 原型有 4 态 | 运行时隐藏「预留（gang 待满足）」 | Pod 绑定结果 | `07` P2-5；K8s 没有 `reserved` 卡位状态，留着就是编状态 |
| 事件「绑定至 gpu-node-01 卡位 #7」 | 可追溯到具体卡位 | 按节点注解 `gpu-pool.fake/alloc` 落位 | kubelet PodResources 的 deviceID | 卡位 = deviceID 尾号，可能不连续（`01` §8） |
| 事件页 导出 JSON | 原型有按钮 | `live.js` 接管 → `exportEvents()` | 前端已拉取的 `EVENTS` 数组 | 导出 `{t, level, message, meta}`；不脱敏（含 namespace / Pod 名），可用于复盘与贴给评审 |
| 事件页 来源区分 | 能看出是谁说的 | 每条 `meta` 尾部「来源 X」 | `podgroup-diff` / `k8s-event`（仅 PodGroup）/ `volcano-condition` / `kueue-condition`（事件只围绕 PodGroup；`kueue-status`、`console-action` 与 Job/Pod 事件均已移除，见 `01` §7） | `01` §7；合并多条时标「合并 N 条」 |

两个口径补充，避免评审追问时答不上：

- **"借用中"的准确读法**：`allocated > capability` 的部分才算借用，和原型一致（`cap=8 / used=10 → 借用 2`），
  占用条上这一段画斜纹。不能用 `allocated − deserved` 算：v1.12 的 proportion 只回写 `root` 的 `spec.deserved`，
  叶子队列常年为空，拿任何"份额"字段兜底都会把"配额内正常占用"误报成借用（`dept-a` 用 4/8 也会显示借用 4）。
  Volcano 不记录"从哪个队列借的"，所以只能推导、不能当事实。
- **"卡位 #N"**：来源于节点注解 `gpu-pool.fake/alloc`（由 `fake-gpu` 读 kubelet PodResources 写入），
  即 kubelet 真实分配的 deviceID 尾号，可以和 `kubectl describe pod` 里的设备占用对照；
  注解缺失时才退回"按请求数顺序占位"，那种情况下的序号只能人读，不能当物理 index。

## 7. 结论：控制台的三条铁律

1. **不显示拿不到的数字**：要么来自 API，要么是**有公式且标注为推导**的值；
2. **不为好看编状态**：没有 `reserved` 就不画 `reserved`，宁可让"gang 进度"待在任务详情里；
3. **每个告警可下钻到证据**：排队原因必须能落到 `Queue.status / PodGroup.conditions / Node.allocatable`
   三者之一，前端弹窗直接列出这些字段的当前值，评审时可以当场 `kubectl` 对照。