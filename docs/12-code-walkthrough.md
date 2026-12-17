# 代码解析：控制台是怎么把集群状态拼成一句话的

这份文档跟着代码走，不重复设计说明里的取舍，只回答「某个文件为什么这么写、这段逻辑在防什么」。按下面的顺序读，一条链路能一次走通：`main.go` → `kube.go` → `reason.go` → `events.go` → `api.go`/`webapi.go` → `web/live.js`，潮汐与插件单独两支。

| 文件 | 行数量级 | 一句话职责 |
|---|---|---|
| `backend/main.go` | 130 | 启动、路由表、静态文件与文档入口 |
| `backend/kube.go` | 1240 | 从 apiserver 采一份快照，全部口径的源头 |
| `backend/reason.go` | 740 | 每个作业折成一个原因码 + 证据 |
| `backend/events.go` | 1000 | 快照 diff 出调度事件，合并、排序、写卡位 |
| `backend/audit.go` | 105 | 人的写操作记一条，落 JSON Lines |
| `backend/api.go` | 2060 | 视图模型 + 12 个写接口 |
| `backend/webapi.go` | 300 | 把快照翻译成原型那四个数组 |
| `backend/tdm.go` | 555 | 潮汐窗口的读、写、算 |
| `backend/tidewatch.go` | 200 | 窗口外自己驱逐 preemptable Pod，替代 Volcano 的 shuffle |
| `backend/web/live.js` | 850 | 覆盖原型数组、调原型渲染、接管占位按钮 |
| `scheduler-plugin/zoneaware/zoneaware.go` | 160 | 一个 nodeOrderFn 打分钩子 |

## 1. 启动与路由：为什么 `routes()` 单独一个函数

`main()` 只做四件事：解析 flag、建集群客户端、起快照循环、`ListenAndServe`。真正的路由被抽成 `routes(app)`，原因是本地自测要用同一个 `App` 配 fake clientset 起同一套路由（`localtest_test.go` 里就是这么调用的）。路由如果写死在 `main` 里，端到端测试就只能另抄一份，抄的那份一定会和线上漂移。

`main.go:106` 之后的静态文件处理有两个细节值得记：

- `index.html` 是读出来做一次字符串替换再发出的：把 `src="/live.js"` 改成带启动时间戳的 `src="/live.js?v=xxx"`。文件本身一个字没动，但每次重启进程浏览器就会拉新脚本。只加 `Cache-Control: no-store` 不够——页面早就加载完了，点开的还是内存里那份旧 JS，表现成「改了表单但页面完全没变」，2026-12-16 实际踩过。
- `/favicon.ico` 回 204 而不是 404，免得控制台挂一条红的「加载失败」，被当成接口坏了。

## 2. 采集层 `kube.go`：顺序是硬的

`cluster.snapshot()` 的调用顺序不能随便调：

```
nodes / pods（一次全量 List）
  → PriorityClasses
  → loadClusterQueues    ← 配额真身，必须最先
  → loadQueues           ← Volcano 影子队列，用 CQ 的数字覆盖 capability
  → loadBatchJobs        ← 宿主作业，必须先于 PodGroup
  → loadJobs             ← PodGroup 归并 + Pod 实算
  → loadWorkloads        ← Kueue 账本，最后贴回每个作业
  → loadSchedulerInfo
```

四条硬依赖：

1. **ClusterQueue 先于 Queue**。Volcano Queue 已经不写 `capability`，页面上的配额只能从 `cq-<queue>` 的 `nominalQuota` 借过来；顺序反了就会显示 0。
2. **batch Job 先于 PodGroup**。Kueue 管控的作业是普通 Job，它的 PodGroup 由 volcano controller 生成、名字是 `podgroup-<uid>`。不先有宿主 Job，这个 PodGroup 只能被输出成一个「没有名字、replicas=0」的任务——评审报告里那批 UUID 任务就是这么来的。
3. **PodGroup 只补充，不造任务**。`loadJobs` 用 `ownerReferences` 里 `kind=Job` 找宿主，找不到再退回 `volcano.sh/job-name` 标签或同名匹配；三条都不中才标 `Orphan: true` 并显式显示为「无宿主 PodGroup」，不伪装成正常任务。
4. **Pod 归属走三条路**：`volcano.sh/job-name`（Volcano 作业）、`job-name`（Job 控制器）、`ownerReferences`。少一条就会出现「有 Pod 在跑，但任务是 0 卡、绑定节点为空」。

`snapshot()` 里还有几个口径是踩过坑才定下来的：

- `podAlive()` 把 `Succeeded/Failed` 和 `deletionTimestamp` 非空的 Pod 都排除。驱逐瞬间 Pod 还在，但已经不该算占卡——否则页面上「刚驱逐完还是满的」。
- 节点卡数先读 `allocatable`，为 0 才退回 `capacity`。读 `capacity` 会把「被系统预留掉的卡」也算成可用。
- 未绑定的 Pod 也要进快照，否则排队作业在任务详情里会显示「没有 Pod」。
- `snapshot.Problems` 是给页面顶部告警条用的，读不到的每一类对象都往里放一句可读的话，不静默。

## 3. 原因分类器 `reason.go`：顺序就是优先级

`explain()` 外层只做一件事——把 `Label` 和最终 `Code` 对齐。早期版本在函数开头就把 `Label` 设成「资源等待」，之后只改 `Code`，于是连「已调度」的弹窗都写着「资源等待（running）」。现在 `Label` 由 `reasonLabels[res.Code]` 统一决定，一个入口。

`explainInner()` 的判定顺序（前一条命中就返回，不再往下走）：

| 顺序 | 判据 | 结论码 |
|---|---|---|
| 0 | `Orphan`（无宿主 Job 的 PodGroup） | `orphan` |
| 0.1 | Job 处于 suspend 且 0 个 Pod | `suspend`，再细分成 `frozen` / `ready-timeout` / `preempted` / `quota` |
| 0.2 | `Failed` / `Succeeded` | 终态优先于一切排队归因 |
| 1 | 有 Running Pod | `running` |
| 1.0 | 队列 `stopPolicy=Hold` | `frozen` |
| 1.5 | Workload 明确写着 `WaitingForQuota` | `quota`（用 Kueue 原话） |
| 2 | 亲和/选择器候选节点为空 | `affinity` |
| 3 | 整组需求 > 集群空闲，或按节点分布凑不出 minMember 个 Pod | `gang` |
| 3.5 | 已准入、Pod 已建、running < minMember | `admitted` |
| 4 | 队列 allocated + 需求 > capability | `quota`（份额口径） |

几条容易写错的地方，代码里都留了注释：

- **0.1 必须细分**。冻结队列里提交的作业也是「Job 在、Pod 没有」，但它等的是人工解冻，不是配额；`ready-timeout` 是配额给过又退回，也不是「等配额」；`preempted` 更要在「配额不足」之前说，因为 `kubectl describe` 里读到的是 Preempted，页面只报配额不足等于把因果链第一环丢了。
- **1.0 的冻结判据优先用 Workload 的条件原话**（`QuotaReserved.reason=Suspended`，message 形如 `ClusterQueue cq-x is inactive`），队列行状态只作兜底。队列对象有可能被手工改过，Workload 上的话是 Kueue 自己写的。
- **3 的 capacity 口径**：`capacity` 是「全集群还能放下多少个这样的 Pod」（`单节点最大可放 Pod 数 × 候选节点数`），不是单节点上限。早期两个数混在一句话里，出现过「单节点最多 3 个 / 单节点最大空闲 2 卡」这种自相矛盾。
- **3.5 与 4 的分界**：已经准入的作业不该再被告知「按份额放不下」，那会把准入和落地两件事混成一件。
- **4 必须是「整组需求」**。6 Pod × 1 卡的作业塞进 capability=4 的队列，第一个 Pod 放得进去，整组永远进不去——单 Pod 比大小永远发现不了。

`quotaHeadroom()` 单独算「卡在 nominal 还是 borrowingLimit」，因为这两种情况的处置方向相反：前者要等别人释放，后者要调上限。

## 4. 事件层 `events.go`：只讲 PodGroup 的事

### 4.1 入口过滤

`jobScoped(kind)` 只放行 `podgroup`，而且过滤放在 `add()` 的入口而不是展示层：环形缓冲里根本不存 Job/Pod 的流水，翻页和计数不会被稀释。代价是「被驱逐」这类 Pod 级事实进不来——手动驱逐走的是 `Workload.spec.active=false`，Kueue 记成 `Evicted(Deactivated)`，被 `isPreemptEviction()` 排除，所以只落审计、不进事件。这是已知缺口，设计说明里写明了。

### 4.2 三条防刷屏机制

1. `seen[ID]` 去重。ID 用 `纳秒-seq-subject` 组合，不能只用时间戳：Windows 上同一次快照连发两条常拿到相同纳秒值，第二条会被当成重复丢掉。
2. **合并窗口**：同 kind + 同 subject + 同 message + 同 level，10 分钟内只留一条并 `Count++`，时间戳取最新。第三轮统计里 257 条有 92 条是重复，全靠这条压下去。
3. **按时间插入**，不是头插。三个来源（快照 diff、k8s Event、抢占账本）追加时机不同，头插会让 16:15 的事件排在 17:36 前面，时间线失去追溯价值。

### 4.3 卡位文案：上一轮的真实卡位

整组结束/失败时 Pod 已经没了、节点注解也被清了，事件正文仍要说出回收的是哪几张卡。做法是 `slotText` 旁路缓存：落地那一刻把「`gpu-node-01 卡位 #1、#3-#4`」存进 `eventStore.slotText`，结束时直接取。注解还没回写时**不猜格号**，先发一条只带节点和卡数的落地事件，等真值到齐再补一条「卡位落定」，两条都有据可查。

### 4.4 `diff()` 里的事件分支

快照前后对比，产出的是：进入队列、落地（含卡位）、整组结束/失败（含回收卡位）、被抢占（取 `LastPreemptAt` 与抢占方队列）、PodGroup 条件从 False 转 True 的一刻（附 Kueue/Volcano 原话）。`staleGangEvent()` 专门挡一种误报：作业已经被抢占或上一轮遗留，PodGroup 上那条旧的 `Unschedulable(minMember)` 不能再翻译成「gang 无法满足」。

### 4.5 k8s Event 中文化

`ingestKubeEvents()` 只读 PodGroup 相关事件，`zhKubeEvent()` 把 `FailedScheduling` 一类翻成中文，`zhScheduleWhy()` 从消息里抽「0/24 nodes are available: 22 Insufficient nvidia.com/gpu」这类原因并改写成可读句。翻不动的原样保留英文，不硬编。

## 5. 操作审计 `audit.go`：为什么单独一条线

`AuditEntry` 七个字段，动作枚举就是控制台的写接口集合。`add()` 双写：内存环形 500 条 + JSON Lines 追加。选 JSON Lines 是因为 `grep` / `jq` / `logrotate` 都不用适配。

分开的直接原因写在文件头：早期把操作也塞进事件环，点一次冻结会出现两条事件（动作一条、下一轮 diff 一条），看着像点了两下；而且操作记录会把「最新 8 条」挤掉真正有用的调度事实。

## 6. 视图与写接口 `api.go` / `webapi.go`

### 6.1 视图层

`queueViews()` 里 `borrow = max(used−cap, 0)`、`lend = max(cap−used, 0)`，并在 `deserved` 上标注「推导值」；`nodeViews()` 的卡位序号来自节点注解 `gpu-pool.fake/alloc`（kubelet PodResources 的 deviceID），注解缺失才退回顺序填充。

`webapi.go` 只做字段翻译：`jobViews` 输出里 `gpuPerPod` 与整组需求分两个字段，`min` 映射 `PodGroup.minMember`，`running` 用真实跑起来的 Pod 数——第四列要回答「gang 到没到」，拿两个配置值相除永远是个常量，跟有没有跑起来无关。

### 6.2 提交作业：两个对象，顺序不能反

`handleSubmitJob()`（`api.go:1563`）先造 PodGroup、再造 batch Job：

- PodGroup 定 gang 形状（`minMember`、`queue`、`priorityClassName`），标签 `scheduling.volcano.sh/group-name` 是 gang 插件读的那个，注解 `scheduling.k8s.io/group-name` 同时保留给 Kueue 与 podgroup-controller，两边指向同一个 PodGroup。
- PodGroup 必须**先建**。Job 一旦被 Kueue 放行，Pod 会立刻出现；那时若 PodGroup 还不存在，Volcano 会自己补一个 `podgroup-<uid>`，gang 语义就对不上了。
- `minResources` **只写 cpu / memory，不写 GPU**。Volcano 的 overcommit/proportion 会把 `minResources` 当「入队要占的额度」，任何带 GPU 的写法都会被判 `queue resource quota insufficient`，表现成「Kueue 说已准入、Pod 也建了，就是不落地」。
- Job 标 `suspend: true`、label `kueue.x-k8s.io/queue-name: lq-<queue>`，准入闸门交给 Kueue。
- 软偏好（可用区、网络）只写注解给 zoneaware 打分；硬亲和写 `required nodeAffinity` 到 `topology.zone`，且提交前先校验这个区真实存在（否则整组永远 Pending，是输入错误不该让调度器背锅）。
- 超额**不返回 409**，只在「队列已满且集群空闲也不够这次最小可运行集」时给一句预警。排队交给 Kueue，作业保持 suspend、一个 Pod 都不创建——干净排队，而不是先造一批 Pending Pod 再去抢。

### 6.3 置顶：改的是 Workload，不是 PodGroup

`handlePriority()`（`api.go:722`）：

- `mode=top` 时取**全集群所有 Workload 的最大优先级 + 1**，而且必须实时读，不能用 2 秒前的快照（连点两次会读到同一个旧 max）。
- 只 patch `Workload.spec.priority`。改 PodGroup 没用——实测把 `PodGroup.spec.priority` 打到 100000，Workload 仍是 0，Kueue 照旧 FIFO。想用 PriorityClass 承载这个数字也不行：`PriorityClass.value` 是不可变的。
- Job 的 Pod 模板不动，`spec.template` 是 immutable 字段，patch 会被服务端拒绝；优先级进模板这件事放在提交时做。

### 6.4 驱逐：先停 Job，再停 Workload，最后删 Pod

`handleEvict()`（`api.go:1033`）三步，顺序有原因：

1. `Job.spec.suspend=true`——batch Job 的 Pod 由 Job 控制器重建，直接删 Pod 等于什么都没发生。
2. `Workload.spec.active=false`——只挂 suspend 不够：Kueue 会把 Workload 标成 Requeued 重新排队，配额一空立刻再准入、Pod 被重建，用户看到「刚驱逐又占回去」。
3. 删 Pod，`deleted==0` 就返回 500，不写「删了 0 个还报成功」的假证据。

`handleResume()` 是反向操作：`active=true` + `suspend=false`，作业回到准入队尾，能不能落地仍由 Kueue 决定。

## 7. 潮汐 `tdm.go`：用 map 改配置，不用字符串替换

`parseWindow()` 接受 `HH:MM-HH:MM`，起始 ≥ 结束自动判定跨夜（`Cross`），`covers()` 与 `nextSwitchAt()` 都只在一处判跨夜，页面右上角显示「还有多久切换」靠的就是后者。

`applyTDM()` 的操作对象是调度器 ConfigMap 解析出来的 map：`tdm.revocable-zone.<zone>` 写窗口，`tdm.evict.period` 写 20s；没装过 tdm 就挂到最后一层 tiers。用 map 而不是字符串替换，是因为手写 YAML 的缩进与引号很容易被替换坏，改坏一次整个调度器起不来。

配置只在调度器启动时读一次，所以 `tdmRestart()` 给 Deployment 的 Pod 模板打一个 `gpu-console/restartedAt` 注解触发滚动重启——不重启等于白改。

`tdmCurrentState()` 全部实时读，不缓存：网关状态、窗口、当前是否在窗内、下一次切换时刻、哪些节点被标了 `volcano.sh/revocable-zone`。

`dropShuffle()` 在启用时把 `actions` 里的 `shuffle` 摘掉——越窗驱逐改由 `tidewatch.go` 自己执行，留着 shuffle 会和控制台抢着删同一批 Pod，还会撞它那个 `Resource.Sub` panic（见第 8 节后的「潮汐驱逐」）。

## 7.1 潮汐驱逐 `tidewatch.go`：为什么不用 Volcano 的 shuffle

`runTideWatch()` 是 `main()` 里起的第二个 goroutine，10 秒一跳，`tideTick()` 每轮做四件事：读 `tdmCurrentState()` → 不在「已启用且窗口外」就直接返回 → 列出带 `volcano.sh/revocable-zone` 的节点 → 从全量 Pod 里挑出这些节点上带 `volcano.sh/preemptable: "true"` 且非 Terminating 的 Pod。

挑选逻辑抽成了纯函数 `pickTideVictims()`：按作业分组、组内按名字排序、每轮最多 2 个且每个作业只删 1 个。这样单测可以不碰集群，直接把「排序稳定 / 每作业一个 / 受 limit 约束」三条钉死。

删除用 `Pods.Delete` + `gracePeriodSeconds=0`，删完写一条 `tdm-evict` 审计。Pod 被删后由作业控制器重建，新 Pod 因窗口外进不了 revocable 节点，回到 Pending——「整组让位」的效果就是这么来的。

为什么不用 Volcano：tdm 插件的 `victimsFn` 只报候选，执行删除的只有 `shuffle`（v1.12.0 里 `ssn.VictimTasks()` 的唯一调用者），而它每次 `Evict` 都可能撞 `panic: resource is not sufficient to do operation`（`NodeInfo.RemoveTask` 二次扣账），实测三次驱逐崩两次、调度器 CrashLoop 一轮。放到控制台侧执行后，同一套场景 `restartCount` 全程为 0。

## 8. 调度插件 `zoneaware.go`：一个函数和两个坑

插件只在 `OnSessionOpen` 里注册一个 `AddNodeOrderFn`，打分逻辑 30 行：命中 `topology.zone` 加 `zoneWeight`，命中 `network.class` 加 `networkWeight`，两个都没提就给中性分 50，节点带 `volcano.sh/revocable-zone` 或 `volcano.sh/revocable-node=true` 再减 50，最低 0。

两个必须知道的坑：

- **权重必须和 nodeorder 同量级**。这些分是直接加到 nodeorder 分数上的，Volcano 不做归一化，而 nodeorder 内部 `leastAllocated + balancedAllocation` 就是 0–200。权重给 30 会被 nodeorder 的 30+ 分差直接盖掉，偏好形同不存在；线上统一用 100/100。
- **参数解析不能直接用 `framework.Arguments.GetFloat64`**。ConfigMap 里的 `"100"` 是字符串，那个方法只认 float64/int，会静默回退默认值（日志只有一行 warning）。`argFloat()` 自己兼容 string。

插件必须和 volcano-scheduler 一起编译（注册表是编译期注册的），所以有 `build.sh` 打镜像这条路线，见设计说明第 5 节模块 H。

## 9. 前端 `live.js`：不改原型的三个接口

原型用 `var` 声明 `NODES/QUEUES/JOBS/EVENTS`，它们挂在 `window` 上，可以整体赋值——这是「不改渲染逻辑也能喂数据」的前提。`assertPrototype()` 在启动时自检这些数组和 `render*` 函数是否都在，缺一个就报错而不是静默画空。

`apply(d)` 做三件事：整体替换四个数组（保持同一个数组对象，避免闭包引用旧数组）→ 调原型自己的 `renderBars/renderQueues/renderJobs/renderNodes/renderTimeline` → 补几处原型没有的渲染（`paintMinMember` 把第 4 列从「min/replicas」改成「到没到 minMember」、`paintQuotaFlow` 换掉那段示意流水、`paintKPI`）。

`bindPlaceholders()` 每轮重画后都要重跑：原型里 `alert('原型示意：…')` 的按钮是渲染时生成的，不重绑就还是假按钮。

`patchStateTag()` 给 `window.stateTag` 包一层，补「已驱逐」「待准入」两态——原型只认识 Running/Pending/Preempted/正常/冻结，而 suspend 的作业显示成 Pending 会误导成「在排队等卡」。

轮询 3 秒（`POLL_MS`），后端快照 2 秒一刷：读接口永远返回最近一份完整快照，不会读到半份。

## 10. 测试：四层各守一件事

| 文件 | 守什么 |
|---|---|
| `kube_test.go` | `nestedInt64` 能读 Quantity 字符串（apiserver 存的是 `"8"` 不是 8）、四类原因各自的判定、gang 按单节点容量算、PodsReadyTimeout 不误判成抢占 |
| `audit_test.go` | 冻结只写审计、不进事件流 |
| `regression_test.go` | 三轮评审的回归项（终态误报、事件重复、字段同义不同义、队列关闭从 spec 搬到 status 等） |
| `localtest_test.go` | 用 fake clientset 把 `deploy/` 里的真实 YAML 灌进去，跑真实后端（真实解析 → 聚合 → 路由 → 分类器），断言 24 卡 / 8·4·6·4 / 各原因可触达 / 全部接口 200 |

`localtest_test.go` 是这套代码里性价比最高的一份：它抓出过两个真 bug——Queue 的 `capability/allocated/deserved` 之前用 `unstructured.NestedInt64` 直读，真集群里静默读成 0；`explain()` 把「冻结」判定放在「已调度」之前，导致冻结队列里在跑的任务被标成「队列冻结」，和「冻结不影响已运行任务」自相矛盾。

## 11. 读这份代码最容易误解的五个口径

1. `q.Capability` 在页面上一律是 **Kueue 的 `nominalQuota`**，不是 Volcano Queue 的 `capability`（那个字段已经不写了）。
2. `JOBS[].gpu` 是**整组总卡数**（`GPUTotal`），每 Pod 卡数看 `gpuPerPod`；原型里的 `gpu` 同样一直是总卡数（各队列 `used` 能被同队列在跑作业的 `gpu` 求和整除对上），别拿 `pods` 去乘。
3. `borrow` / `lend` 都是**推导值**，不是集群字段。
4. `Paused`（已驱逐）的判据是 `Job.suspend && !Workload.active`，单独的 suspend 只是「还没准入」。
5. 事件流里没有 Pod 级事实，**不是漏了**，是 `jobScoped()` 在入口就挡掉了；要看 Pod 流水请 `kubectl describe`。