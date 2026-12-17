# gpu-scheduler-console 源码解析（架构与数据流）

> 口径：本文按当前工作区源码整理，行号以写作时读到的文件为准（`backend/api.go` 1918 行、`backend/kube.go` 1193 行、`backend/reason.go` 669 行、`backend/events.go` 454 行、`backend/web/live.js` 681 行、`backend/web/index.html` 662 行）。路径均相对仓库根目录。

## 1. 项目定位

一个单二进制 Go 控制台，用来观察和操作「K8s + Volcano + Kueue」GPU 算力池（参见 `README.md`）。核心设计是**准入与放置分离**：

| 层 | 组件 | 管什么 |
|---|---|---|
| 准入层 | Kueue `ClusterQueue` 的 `nominalQuota`、`cohortName`、`stopPolicy` | 队列配额、借用/回收、作业能否放行（batch Job 从 `suspend=true` 变 `false`） |
| 放置层 | Volcano `PodGroup` gang + `Queue`（影子对象，仅 `weight/reclaimable`，不写 `capability`） | Pod 能否凑满 gang、落到哪个节点 |
| 展示层 | 本控制台：2 秒快照 + 原因归因 + 事件；页面 3 秒轮询 | 只读展示 + 有限写操作 |

口径出处：`backend/kube.go:575-580`、`backend/api.go:1222-1233`——队列本体是 Kueue `ClusterQueue`，Volcano `Queue` 只是影子对象；`capability` 不再是配额闸门。

---

## 2. 总体架构图

```
┌────────────────────────────── 浏览器 ──────────────────────────────┐
│  index.html（原型：五页 + renderBars/Queues/Jobs/Nodes/Timeline）   │
│      │ window.NODES/QUEUES/JOBS/EVENTS（被 live.js 整体替换）        │
│      ▼                                                              │
│  live.js：每 3s GET /api/web → apply() → 调原型 render* → 修补静态  │
│      │  表单/按钮（提交、置顶、驱逐、冻结、改配额、新建队列）         │
│      ▼                                                              │
│  audit.html：每 5s GET /api/audit?limit=500                         │
└───────────────────────────────┬────────────────────────────────────┘
                                │ HTTP（全路由无鉴权，main.go:63-80）
┌───────────────────────────────▼────────────────────────────────────┐
│ backend（单 Go 二进制，go:embed web，main.go:17-18）                │
│                                                                    │
│  main.go      路由表、静态资源 + 版本戳（防旧 live.js 缓存）          │
│  docs.go      /README.md、/docs 只读文档服务                        │
│  webapi.go    /api/web：把内部快照翻译成原型字段形状                 │
│  api.go       App 状态、后台刷新循环、全部 HTTP handler              │
│      ├─ kube.go     K8s 客户端 + snapshot 采集（动态/强类型客户端）  │
│      ├─ reason.go   12 类原因码归因器（带 evidence 证据链）          │
│      ├─ events.go   PodGroup 事件环（diff + Workload 条件 + k8s Event）│
│      └─ audit.go    人工操作审计环（500 条）+ JSONL 追加落盘         │
│                                                                    │
│  后台循环（api.go:100-139）：ticker 2s / kick → refreshMu 串行 →    │
│    cluster.snapshot → explain → 写 snap/reasons → diff → ingestKubeEvents│
└───────────────────────────────┬────────────────────────────────────┘
                                │ kubeconfig / in-cluster（kube.go:58-80）
┌───────────────────────────────▼────────────────────────────────────┐
│ 集群侧对象                                                        │
│  Nodes（allocatable nvidia.com/gpu、topology.zone、network.class、  │
│         gpu-pool.fake/alloc 注解）         │
│  batch/v1 Job（suspend、kueue queue-name label、schedulerName=volcano）│
│  Volcano PodGroup / Queue（影子） / Scheduler（自定义镜像含插件）    │
│  Kueue Workload（条件 Evicted/Preempted/QuotaReserved/Admitted）    │
│  Kueue ClusterQueue / LocalQueue                                   │
│  fake-gpu DaemonSet：Device Plugin + 读 kubelet PodResources → 节点注解│
│  volcano-scheduler 插件：zoneaware（打分）+ tdm（时间窗/驱逐）       │
└────────────────────────────────────────────────────────────────────┘
```

调度器配置见 `deploy/volcano/scheduler-configmap.yaml`：`actions: enqueue, allocate, backfill, preempt, reclaim`（**不带 `shuffle`**，越窗驱逐由控制台 `backend/tidewatch.go` 执行），插件链包含 `proportion`、`zoneaware`（zone 100 / net 100）与 `tdm`（两个 zone 的借用时间窗 + `evict.period: 1m`）。

---

## 3. 数据流图

### 3.1 采集主循环（集群 → 快照）

```
main()
  └─ newCluster → newApp → docsRoot → auditLog → go app.run(ctx, *interval)   main.go:30-42
        │
        ▼
  run: ticker(2s) ─┐
        kick   ────┼──► refreshMu.Lock()                                     api.go:100-139
        ctx.Done ──┘         │
                             ▼
              cluster.snapshot(ctx)                                         kube.go:271-364
                ├─ Nodes/Pods/PriorityClasses
                ├─ loadClusterQueues  → nominalQuota / Reserved / Borrowed  kube.go:459-564
                ├─ loadQueues         → 以 CQ 为队列本体，Volcano 仅补 weight  kube.go:581-666
                ├─ loadBatchJobs      → 只收 GPU Job；suspend→Pending        kube.go:370-457
                ├─ loadJobs           → PodGroup 归并宿主 Job；Pod 是占用真身  kube.go:715-870
                ├─ loadWorkloads      → 条件贴回 Job（准入/抢占）            kube.go:872-960
                └─ loadSchedulerInfo  → volcano-scheduler Pod/版本           kube.go:1025-1043
                             │
                             ▼
              for job: reasons[key] = explain(job, snap)                    reason.go:50-62
                             │
                 a.mu.Lock → 写 snap/reasons/lastErr → unlock
                             │
              a.diff(snap)  → PodGroup 相位/抢占/Unschedulable → events     events.go:157-317
              a.ingestKubeEvents(ctx) → 只收 PodGroup 的原生 Event          events.go:325-368
```

要点：
- `refreshMu` 把刷新串行化，ticker 与写后 `kickSnapshot` 不会并发跑 `diff`，避免同一状态变化写两条事件（`backend/api.go:100-139`）。
- `snapshot` 出错只更新 `lastErr`，保留旧 `snap`，页面继续显示上次成功结果（同上）。
- 首次观测时，`CreatedAt` 为空或早于 `startedAt` 的作业视为存量，不补历史事件；新建短作业（Inqueue→Running 秒内完成）也能留痕（`backend/events.go:157-215`）。

### 3.2 提交作业端到端（写 → 集群 → 页面）

```
live.js submitJob() 表单（live.js:405-463）
  └─ POST /api/jobs → handleSubmitJob（api.go:1501）
       ├─ 参数校验：name DNS label / replicas 1..256 / gpuPerPod 1..8 /
       │            minAvailable<=replicas / 软偏好值须为 DNS label / duration 1..86400
       ├─ liveQueue 实时确认队列存在（api.go:1619）
       ├─ 确认 LocalQueue lq-<queue> 存在，否则 400（api.go:1644-1657）
       ├─ 集群空闲卡数是否足够的提示（api.go:1660-1685）
       └─ 创建：
            Volcano PodGroup（minMember、minResources 只含 cpu/memory） api.go:1740-1756
            batch/v1 Job：
              label  kueue.x-k8s.io/queue-name=lq-<queue>
              annotations console.created-by / queue / min-available / duration / zone-preference…
              spec.suspend = true, parallelism/completions = replicas,
              template.spec.schedulerName = volcano, priorityClassName 可空
              group-name 标签 + group-name 注解（指向 PodGroup）     api.go:1758-1830
       ├─ 给 PodGroup 回填 ownerReference（uid 取 Job 的 uid）        api.go:1843-1851
       ├─ audit.add(Action="submit")                                  api.go:1874
       └─ a.refresh(ctx) 同步再扫一次再返回 200                        api.go:1879
                             │
                             ▼  （集群内，非控制台代码）
 Kueue: LocalQueue → 创建 Workload → ClusterQueue 按 nominalQuota / cohort 记账
        ├─ 够 → QuotaReserved/Admitted=True → Job.spec.suspend=false
        │        → Job 控制器创建 Pod（schedulerName=volcano + gang 标签）
        │        → Volcano 按 gang 凑齐、predicates 过滤、zoneaware 打分、选定节点
        └─ 不够/冻结 → 保持 suspend、0 个 Pod，Workload 写 QuotaReserved reason
                       （WaitingForQuota / Suspended）              api.go:1628-1642 注释实测
                             │
                             ▼
 fake-gpu DaemonSet：
   Device Plugin ListAndWatch 报 8 个健康设备 → kubelet 写入 node.status.allocatable
   watchAllocations 每 5s 读 kubelet PodResources → encodeAlloc → patch 节点注解
     gpu-pool.fake/alloc（map[ns/pod][]deviceID）  deploy/fake-gpu/main.go:141-298
   --unhealthy 时另写 gpu-pool.fake/unhealthy（已废弃，控制台不再读）
                             │
                             ▼
 下一次 snapshot → nodeViews 按真实 deviceID 尾号落位，卡位只有 used/free（api.go:438-510）
             → /api/web → live.js apply() 整体替换数组 → 页面显示卡位与新作业
```

### 3.3 页面渲染链路

```
browser  GET / → main.go:95-122 读 embed 的 index.html，注入 /live.js?v=<毫秒base36>，no-store
        GET /live.js → 静态文件 no-store

live.js 启动：assertPrototype()（live.js:647-676）检查挂载点/数组/render 函数，缺了直接停用并提示
  ├─ patchStaticMarkup() 去「预留」图例、「借出」→「可借出」
  ├─ injectAuditNav() 侧栏追加「操作记录」→ /audit.html
  ├─ refresh() 首屏拿不到数据时不画 0，而是显示「数据不可用」
  └─ setInterval(refresh, 3000)

refresh → GET /api/web → webapi.handleWeb（webapi.go:102）
   ├─ queueViews → webQueue：cap/used/borrow（Allocated>Cap ⇒ 借入差）/lend（Cap>Allocated ⇒ 可借出）api.go:230-274
   ├─ jobViews   → webJob：state、有效优先级（Workload.spec.priority 优先）api.go:276-354
   ├─ nodeViews  → webNode：slots 只有 used/free（两态，reserved/fault 都已去掉）api.go:438-510
   ├─ KPI 只统计 Ready 节点（webapi.go:112-138）
   ├─ warnings：s.Problems + NotReady 节点 + 缺 zone/network 标签 + Σcapability>总卡数
   └─ JSON {kpi, queues, jobs, nodes, events, warnings, snapshotAt, scheduler, generatedAt}

apply(d)（live.js:57-82）：
   window.NODES/QUEUES/JOBS/EVENTS = d.*
   → renderBars / renderQueues / renderJobs / renderNodes / renderTimeline×2
   → paintKPI / paintChips / paintQuotaFlow / syncFilters / bindPlaceholders
   → patchJobButtons / paintMinMember / paintJustSubmitted
```

### 3.4 事件与审计双轨

```
【调度事件：集群事实】                        【操作记录：人做了什么】
 PodGroup 相位/抢占/gang data            live.js 按钮/表单
   ├─ diff(s)  比较 pgphase（events.go:157-215）      │
   ├─ Workload Evicted/Preempted 条件                ▼
   │   （LastPreemptAt 为时间、Preemptor 从 preemptor path 提取）  POST /api/queues /state
   │   events.go:217-254、kube.go:968-1023                     /api/queues/{n}/capability
   ├─ PodGroup Unschedulable → 中文化                 /api/jobs /priority /evict
   │   events.go:256-311                                         │
   └─ PodGroup 原生 k8s Event（只收 Kind=PodGroup）              ▼
       events.go:325-383                                   audit.add（audit.go:60-81）
                     │                                      ├─ 内存环 500 条（倒序插入）
                     ▼                                      ├─ JSONL 追加到 -audit-log
            eventStore.add（events.go:59-109）               └─ 去 HTML 标签 plainText
              ├─ 只收 Kind=="podgroup"（Job/Pod/队列变化全拦）
              ├─ 同 kind+subject+msg+level 10 分钟合并 Count++
              └─ 按时间倒序插入，上限 400
                     │
          GET /api/events（limit）            GET /api/audit（limit 1..500）
          /api/web 里带最近 200 条 + 8 条总览   audit.html 每 5s 刷新，可按动作/关键字筛选
```

设计原因见 `backend/audit.go:13-20`：早期人工操作混进事件流，一次冻结产生两条事件，还稀释了最新 8 条；现在两条线完全分离。

### 3.5 置顶（`/priority`）链路

```
live.js bump()（live.js:353-367）POST /api/jobs/{ns}/{name}/priority {mode:"top"}
  → handlePriority（api.go:740-995）
      ├─ mode=top：实时读全集群 Workload max priority + 1（api.go:775-797）
      ├─ 否则 priorityClassValue（api.go:802-815）
      ├─ 第一层：patch Kueue Workload.spec.priority（api.go:820-846）
      ├─ 兼容 VolcanoJob（api.go:854-867）
      ├─ PodGroup 只写 priorityClassName（api.go:870-898）
      ├─ diag：required/runningCards/freeCards/gapCards/preemptableCards/
      │        reclaimableCards/preemptableVictims/reclaimableVictims/effect
      └─ audit("priority") → kickSnapshot()
  → 前端用 diagnosis 里的 preemptableCards/reclaimableCards 弹提示（live.js:360-363）
```

不改 Job 的 Pod 模板：batch/v1 的 `spec.template` 不可变，改 `priorityClassName` 也不会回写已有 Workload（`backend/api.go:730-739`）。

---

## 4. 关键数据结构对照表

| 集群对象 | `snapshot` 字段（kube.go） | `/api/*` 视图（api.go） | `/api/web` 形状（webapi.go） | 备注 |
|---|---|---|---|---|
| Node | `nodeInfo` :92-105（GPU=Allocatable，Zone=topology.zone，Network=network.class，RevocableZone） | `apiNode` :214-228（slots） | `webNode` :71-81（name/model/zone/net/gpu/used/free/ready/slots[]string） | web 只统计 Ready 节点；槽位按 PodResources 注解的 deviceID 尾号落位，只有 used/free（api.go:438-510） |
| Pod | `podSnapshot` :219-227 | 用于 `apiJob.Pods` 与卡位注解 | — | 未绑定 Pod 也进快照，用于判断排队（kube.go:342-351） |
| Kueue ClusterQueue | `clusterQueueInfo` :201-217（Nominal/Reserved/Usage/Borrowed/BorrowingLimit/StopPolicy/Cohort） | `apiQueue` :156-175（capability/used/borrowed/lendable/queued/state/system/role） | `webQueue` :32-43（cap/used/lend/borrow/queued/state） | 配额只认 nominalQuota；冻结看 stopPolicy=Hold（kube.go:615-629） |
| Volcano Queue（影子） | `queueInfo` :168-196（只取 Weight/Reclaimable） | 同上合并 | 同上 | 不写 capability；改配额时清掉残留 capability/guarantee（api.go:1429-1443） |
| Kueue LocalQueue | 不单独建模，写操作时实时 Get/建（api.go:1644-1657、1382-1394） | — | — | 缺 LQ 时 Kueue 不建 Workload，提交前直接拒绝并说明 |
| Kueue Workload | `workloadInfo` :229-249（含 QuotaReason/QuotaMessage/Priority/Conditions） | `workloadViews`（api.go:641-655） | — | 支持 v1beta2/v1beta1 自动探测（kube.go:44-51） |
| batch/v1 Job | `jobInfo` :115-166（Suspended/Admitted/AdmissionCode/WorkloadPriority/LastPreemptAt…） | `apiJob` :177-206 | `webJob` :45-69（gpu/gpuPerPod/pods/min/running/prio/state/node/time/reason/reasonLabel/evidence/zonePref/netPref） | 有效优先级：Workload → PriorityClass → PodGroup（api.go:308-317） |
| Volcano PodGroup | 归并到宿主 Job（ownerReferences kind=Job → label job-name → Orphan）；补 PodGroupPhase/MinMember/Queue/Conditions（kube.go:723-789） | 同上 | — | 调度事件只认 PodGroup 这一层 |
| K8s PodGroup Event | 不进 snapshot；`ingestKubeEvents` 只收 Kind=PodGroup（events.go:325-368） | `/api/events` | `/api/web.events`（t/lv/msg/meta） | 中文进正文、原文进 meta，未知项保留原文 |
| volcano-scheduler Pod | `snapshot.SchedulerVer/Pods`（kube.go:1025-1043） | `handleOverview.scheduler` | `scheduler{name:"volcano",version,healthy}` | healthy=至少存在一个该标签的 Pod |

---

## 5. 逐模块解析

### 5.1 `backend/main.go`（124 行）
- 嵌入 `web`（`:17-18`）；flag/env 参数（`:20-28`）；启动 `newCluster → newApp → docsRoot → auditLog → go app.run`（`:30-42`）。
- 路由表（`:63-80`）：12 个 GET + 6 个 POST（提交、置顶、驱逐、新建队列、改状态、改配额），另有文档入口与静态资源。
- 静态资源带版本戳：`/live.js` 注入 `?v=<base36 毫秒>`，配合 `no-store`，防浏览器旧脚本缓存（`:95-122`）；`/favicon.ico` 返回 204。

### 5.2 `backend/api.go`（1918 行）
- `App` 状态（`:36-65`）：`snap` + `reasons` 只在 `mu` 下整体替换，读路径走 `current()` 拷贝（`:141-152`）。
- 视图派生：`queueViews`（`:230-274`）剔除 root/default、算 borrowed/lendable；`jobViews`（`:276-354`）state 兜底、最近抢占事件映射成 `Preempted`、有效优先级排序；`nodeViews`（`:438-510`）卡位两态。
- 写操作：`handlePriority`（`:740-995`）、`handleEvict`（`:1051-1120`）、`handleQueueState`（`:1156-1220`）、`handleQueueCreate`（`:1234-1320`）、`handleQueueCapability`（`:1400-1450`）、`handleSubmitJob`（`:1501-1890`）。
- 一致性细节：写操作先用 `liveQueue` 实时读 apiserver，不信任 2 秒前快照（`:1122-1153`）；写后 `kickSnapshot`，提交直接同步 `a.refresh(ctx)` 再返回（`:1879`）。

### 5.3 `backend/kube.go`（1193 行）
- GVR 常量集中在 `:24-40`；`snapshot()` 加载顺序有依赖（`:353-362`）：先 CQ，再 Queue，再 batch Job，再 PodGroup 归并，再 Workload，再调度器。
- `nestedInt64`（`:1093-1106`）处理 ResourceList 字符串 quantity。
- `parseSchedulingHints`（`:1178-1184`）目前只读 `nodeSelector`，且只被 vcjob 解析函数 `parseVcTasks` 调用；当前 batch Job 路径直接读 Pod 模板的 `NodeSelector/Affinity`（`:412-418`）。

### 5.4 `backend/reason.go`（669 行）
- 12 个原因码与中文标签（`:13-48`），`explain` 顺序：
  1. Orphan → orphan；
  2. Kueue 管控、`suspend` 且 0 Pod → 「已准入等 Pod」/「等配额」/「被抢占」/「队列冻结」（`:81-138`；`admissionFrozen` 以 Workload QuotaReserved reason=Suspended 为权威，队列状态兜底，`:362-380`）；
  3. Kueue 明确 `WaitingForQuota` → quota，Detail 用 Kueue 原文，并检查 `BorrowingLimit` 打满（`:140-190`）；
  4. 终态 → failed/succeeded（`:193-218`）；
  5. 运行中作业不参与排队归因，再判队列冻结；
  6. 其余用空闲卡数、候选节点、亲和/污点做 gang/quota/affinity 推断，证据来自 `quotaHeadroom`、`freeNodesBrief`、条件原文等（`:385-669`）。

### 5.5 `backend/events.go`（454 行）
- `eventStore` 用 `seq` 生成 ID（`:32-35`）；入口 `jobScoped` 只保留 podgroup（`:55-62`）；10 分钟窗口内合并同文事件并累加 `Count`，按时间倒序插入，上限 400（`:76-108`）。
- `diff` 围绕 PodGroup 相位（`:157-215`），正文写卡数；Workload Evicted/Preempted 条件生成抢占记录（`:217-254`）；Running=0 的作业生成 Unschedulable 记录（`:256-311`）。
- `ingestKubeEvents` 只收 PodGroup 原生事件，message 走词表翻译 `zhScheduleWhy`（`:325-419`）；`eventTime` 按 lastTimestamp→firstTimestamp→eventTime→creationTimestamp 回退（`:435-452`）。

### 5.6 `backend/audit.go`（124 行）
- 500 条环形缓冲（`:30`）+ JSONL 追加文件（`:41-57`），打开日志文件失败仅警告、不中止；`add` 去 HTML 标签（`:60-81`、`:104-122`）。Action 覆盖 freeze/unfreeze/quota/queue-create/submit/priority/evict（`:21-28`）。

### 5.7 `backend/webapi.go`（295 行）
- 只做视图翻译，前端不接触 K8s 形状（`:10-16`）。
- 卡池只算 Ready 节点并给 NotReady 告警（`:112-138`、`:259-264`）；机型优先级：`gpu-console/model` 注解 → `instance-type` → `kubernetes.io/instance-type`（跳过 k3s/kind 等发行版名）→ `gpu-type` → 默认（`:190-214`）。
- 告警集合：`s.Problems`、NotReady、缺 zone/network 标签、Σ集群配额 > 总卡数（`:259-282`）。

### 5.8 `backend/docs.go`（111 行）
- 文档不 embed，运行时从 `-docs` 根目录读：`docs/` 在 backend 模块外不允许 `..` embed，且文档修改不该要求重编译（`:12-23`）。`/docs/<name>` 做 `..` 校验（`:40-44`），`?raw=1` 返回 markdown 原文（`:61-65`）。

### 5.9 前端
- `web/index.html`（662 行）：保留原型结构，末尾一行 `<script src="/live.js"></script>`（`:660`）。`showQueue`（`:633-649`）**未被 live.js 覆盖**（grep 仅有 `window.showJob` 的覆盖，见 `live.js:231`），弹窗文案仍停留在旧架构，见 §7。
- `web/live.js`（681 行）：首屏先隐藏避免示意数据闪现（`:16-24`）；`apply`（`:57-82`）整体替换数组后调原型 render；`paintQuotaFlow`（`:87-114`）把队列页示意代码框换成真实配额说明；表单统一用 `formModal`（`:268-306`）；提交后 4 次 700ms 短补刷并高亮新行（`:477-498`）；`paintMinMember` 把原型静态列改为 running/min 口径（`:507-542`）；启动自检 `assertPrototype`（`:647-676`）。
- `web/audit.html`（210 行）：每 5 秒拉 `/api/audit?limit=500`，支持动作筛选与关键字过滤，显示审计文件路径；动作标签表在 `:145`。

### 5.10 集群侧与插件
- `deploy/fake-gpu/main.go`：Device Plugin 注册 8 卡 + `watchAllocations` 每 5 秒读 PodResources 写节点注解（`:141-220`）+ `publishUnhealthy`（`:272-298`，写 `gpu-pool.fake/unhealthy`；控制台自 2026-12-16 起不再读取，仅留作造障演示开关）。
- `scheduler-plugin/zoneaware/zoneaware.go`：`OnSessionOpen` 注册 `AddNodeOrderFn`（`:95-112`）；`score` 中 zone 命中加 zoneWeight、net 命中加 networkWeight、无偏好给 50 分中性分、可撤销区扣 50 且下限 0（`:116-152`）；`argFloat` 兼容 ConfigMap 字符串参数（`:74-91`）。
- `scripts/up.sh`（101 行）：9 步幂等拉起 kind → fake-gpu → 自建 scheduler 镜像 → Volcano → Kueue → 队列 → 控制台；结束前 `curl /api/overview` 等待就绪（`:88-89`）。

---

## 6. 设计亮点

1. **准入与放置两套账各自一个权威来源**：队列配额/占用/冻结只看 Kueue；gang 与实际占卡看 Volcano PodGroup + Pod。写操作按这个边界改对象（提交写 LQ label、置顶写 Workload.spec.priority、冻结写 CQ.stopPolicy）。
2. **原因归因带证据链**：`reason.go` 不只给结论，还把 Kueue 条件原文、队列 nominalQuota/Reserved、候选节点列表写进 `evidence`，前端任务详情原样展示（`backend/reason.go:140-190`、`backend/api.go:717-724`）。
3. **事件只围绕 PodGroup**：入口过滤而非展示层过滤，环形缓冲不被 Pod 流水稀释；同文合并 + 序号 ID 避免 Windows 粗时间戳撞 ID（`events.go:32-35`、`:55-62`）。
4. **审计与调度事件分离**：人工动作只进 audit 环 + JSONL，可从文件追溯。
5. **设备级卡位**：读 PodResources 真实 deviceID，而不是按请求数顺序占位；卡位只有 used/free，故障色已删除（`api.go:438-510`）。
6. **写前实时读**：`liveQueue` 绕开 2 秒快照缓存，刚建/刚解冻的队列不会被误判（`api.go:1122-1126`）。
7. **批量写的一致性**：Job 创建失败回滚 PodGroup（`api.go:1834-1835`）；新建队列失败回滚 CQ（`api.go:1300`）；驱逐先 `suspend` 再删 Pod，否则 Job 控制器立刻重建（`api.go:1091-1100`）；删除 0 个报 500 而不是假成功（`api.go:1108-1114`）。
8. **版本戳 + 原型自检**：`/live.js?v=` 防缓存，`assertPrototype` 在 DOM 结构变化时明确停用而非白屏。
9. **对演示数值的显式约束**：`minResources` 只写 cpu/memory、不写 GPU，避免 Volcano 二次限额（`api.go:1712-1725`）；超额提交不再 403，交给 Kueue 排队并带 `queued:true` 提示。

---

## 7. 当前源码下可确认的限制与观察

- **全路由无鉴权**：`main.go:63-80` 的 18 个路由没有认证、CSRF 或来源校验，写接口可直接 POST 改配额、冻结队列、删 Pod；属于演示/内网定位。
- **队列详情弹窗仍是原型旧文案**：`index.html:633-649` 的 `showQueue` 未被 `live.js` 覆盖，仍显示「capability 是该队列的硬上限」和 Volcano `Queue.spec.capability` 的 YAML；当前设计已把配额统一到 Kueue `nominalQuota`、Volcano 不再写 capability，页面文案与实际架构不一致。
- **审计只记成功路径**：校验失败/404 等拒绝路径直接返回错误 JSON，不写审计（如 `api.go:1405-1411`、`:1436-1442`）。审计环进程内从头开始，文件里虽有旧记录但 `/api/audit` 不回读文件。
- **`GET /api/events` 的 limit 未做上限截断**（`api.go:680-688` 直接接受任意正整数），依赖调用方自律。
- **文档对 H 的验证状态不一致**：`README.md:79` 写 H 已于 2026-12-16 真集群四用例通过，而 `README.md:131-133` 仍写 H/I 只在设计层面成立、无实机证据；以哪条为准需维护者确认。
- **旧缺陷状态**：`live.js` 置顶提示已改用 `preemptableCards/reclaimableCards`（`live.js:360-363`），旧字段名已不存在；`parseQueue` 同时读 `spec.state` 与 `status.state`（`kube.go:691-696`）。
- 本文档为静态源码阅读结论，未执行测试或构建。
