# 07 · 第三方评审报告的缺陷与修复记录

来源：`算力池调度控制台-用户测试报告.md`（用户视角，2026-12-13 17:30–17:45，对象是本仓库的
`console.exe` 连真集群 `k3s v1.37 / Volcano v1.12.0`）。

总体判断：**报告的核心结论成立**——「集群侧是真的，任务侧是错的」。P0 三项不是同一个 bug，
而是同一个缺口的三层表现：控制台只加载 `VolcanoJob` 与 `PodGroup`，**从未加载 `batch/v1 Job`**，
于是 Kueue 准入的作业没有宿主记录，其 PodGroup 只能被当成一个独立任务输出，字段又在 fallback
分支里被算成 0 / 负数。本文逐条记录「判断 → 修法 → 验证」。

修复后真集群证据：`docs/evidence/live-after-fix.json`（同一份集群、同一时刻的
overview / jobs / queues / workloads / meta / events）。

---

## 1. 缺陷对照表

| 编号 | 报告结论 | 我的判断 | 修法 |
| --- | --- | --- | --- |
| P0-1 | 任务列表把 PodGroup 当任务：UUID 名、`replicas=0`、`pending=-3`、0 卡、无绑定节点 | **成立** | 新增 `loadBatchJobs()` 加载 `batch/v1 Job`；PodGroup 一律按 `ownerReferences(kind=Job)` 归并到宿主；`replicas / gpuPerPod / gpuTotal / running / pending / nodes` 全部从 Pod 实算；`pending` 加 clamp；孤儿 PodGroup 显式标记 |
| P0-2 | 总览 8 卡 vs 节点 4+4 vs 任务 0–1 卡，三页互相矛盾 | **成立**（P0-1 的下游） | 字段统一由 Pod 反算后，任务页卡数之和 = 节点页已用卡数；localtest 里把这条等式做成断言 |
| P0-3 | Kueue 作业在控制台完全不可见，`/api/meta` 的 `workloads` 恒 0 | **成立，且是两个独立缺陷叠加** | ① 加载 `batch/v1 Job`（P0-1）；② `gvrWorkload` 不再写死 `v1beta1`，改为 v1beta2 → v1beta1 探测；新增 `GET /api/workloads` 与队列页 Workload 面板 |
| P0-4 | `POST /api/queues/{name}/state` 无校验，`{"state":"Bogus"}` → 200 并写进集群 | **成立** | 白名单 `Open / Closed / Closing`，其余 400；队列不存在 404（走实时 Get，不看快照缓存） |
| P1-1 | Running 任务的「排队原因」写「资源等待（running）」，资源 0 卡，kubectl 命令行指向不存在的对象 | **成立，而且是两个 bug** | ① `reasonResult.Label` 在函数开头初始化为「资源等待」后从不更新 → 改为按最终 Code 回填；② kubectl 命令按 `Kind` 生成（vcjob / job / podgroup），PodGroup 名取真实归属名 |
| P1-2 | 事件时间线乱序；零值时间被格式化成 `1/1/1 08:05:43` | **成立** | `eventStore.add` 改为按时间倒序插入（原为头插）；`eventTime()` 按 lastTimestamp → firstTimestamp → eventTime → creationTimestamp 取值并过滤零值 |
| P1-3 | 自造事件文案错误：把 state 当「分配量」打印；置顶文案 priorityClass 为空 | **成立** | 队列事件拆成「状态变化」与「分配量变化」两句；`priorityClass` 只在真正解码失败时才用默认值（显式传空串不再覆盖默认） |
| P1-4 | 错误语义不一致：不存在队列 500、evict 不存在返回 200+deleted:0、priority 失败 500 | **成立** | 统一 404（不存在）/ 400（参数非法）/ 409（状态冲突，如无 Pod 可删、队列冻结）/ 500（真实故障）；`deleted=0` 不再记成功事件 |
| P1-5 | 队列视图混入 `default` / `root`；`capability=0` 被标「超额」；KPI「跨队列借用 8 张」来自 default | **成立，但定性偏轻** | `root` 从队列视图剔除；`default` 标为系统队列（`system=true`、`role=system-default`），不参与借用/可借出统计；「超额」判定改为 `capability>0 && used>capability`；另外把「default 有占用」升级为一条口径告警（见第 3 节） |
| P1-6 | 列表 `gpuPerPod=1`，详情 `0 卡/Pod`、`replicas=0` | **成立** | 详情改为复用 `apiJob` 视图模型（列表与详情同一套字段、同一套算法），不再返回内部 `jobInfo` 的大写字段 |
| P1-7 | 按真实作业名 `kueue-infer-4p` 搜不到，只能搜 UUID | **成立**（P0-1 的下游） | 任务名就是宿主作业名；搜索范围扩展到队列名、节点名、Pod 名、PodGroup 名 |
| P2-1 | 原型里的「新建队列 / 提交任务 / 改配额」入口被移除 | **成立** | 三个入口全部恢复，并接真实写接口：`POST /api/queues`、`POST /api/jobs`、`POST /api/queues/{name}/capability` |
| P2-2 | `/api/jobs?queue=` 无效；`limit=-5` 不校验 | **成立** | `handleJobs` 支持 `queue` 与 `limit`（正整数，否则 400） |
| P2-3 | `/favicon.ico` 404 | **成立** | 内联 SVG data URI 作 favicon |
| P2-4 | 3 秒刷新重绘导致按钮 element 失效 | **成立** | 弹窗打开或输入框聚焦时暂停自动刷新 |
| P2-5 | 节点卡位图例保留「预留（原型概念）」占位文案 | **成立** | 图例移除该项（当前版本确实没有预留态） |

报告「通过项」中被我复核确认的部分：真实集群接入（`scheduler=volcano v1.12.0`、3 节点 24 卡）、
卡位真实、队列 `8/4/6/4` 与 `deserved 4/2/3/2`、冻结/解冻与置顶真实写入。

---

## 2. 修复要点（代码位置）

### 2.1 任务建模：宿主作业优先，PodGroup 只做补充

`backend/kube.go`

- `loadBatchJobs()`：List 集群内所有 `batch/v1 Job`，只收「容器 requests/limits 里有
  `nvidia.com/gpu`」的作业（否则 kube-system 里的 CPU 批处理会把任务列表冲掉）；
  `parallelism → replicas`、模板容器 GPU → `gpuPerPod`；
  `suspend=true`（Kueue 未准入）折算成 `Pending`，不会显示成「已调度」。
- `loadJobs()`：
  - PodGroup 归属只看 `ownerReferences(kind=Job, name)`，退路是 `volcano.sh/job-name` label，
    再退到同名匹配；三路都没有才建 `Kind=PodGroup, Orphan=true`。
  - Pod 归属走三条路：`volcano.sh/job-name` → `job-name`（batch 控制器）→ `ownerReferences`。
    少走任何一条，就会出现「Pod 在跑但任务是 0 卡」。
  - 有 Pod 时 `replicas/gpuPerPod/gpuTotal/running/pending/nodes` 全部以 Pod 为准；
    `pending` 一律 `>= 0`（原实现 `minMember - running` 会算出 -3）。
- `parseQueue()`：列表与「按名实时读取」共用同一套解析，避免刚建的队列被判 404。

### 2.2 原因分类器

`backend/reason.go`

- `explain()` 拆成两层：`explainInner()` 负责判定，外层只负责把 `Label` 与最终 `Code` 对齐。
  这一条修的就是「Running 任务显示资源等待（running）」。
- 新增两类结论：`suspend`（Kueue 未准入，Pod 还没创建）、`orphan`（PodGroup 无宿主 Job）。
- 配额判定从「按单 Pod 比较」改为「按整组需求比较」：6 Pod × 1 卡塞进 `capability=4` 的队列
  （本轮改造**当时**的队列额度字段还是 Volcano `capability`，现在同位置读 Kueue `nominalQuota`），
  第一个 Pod 放得进去、整组永远放不进去——这才是配额不足的真实形态。
- `queueFrozen()` 只认 `Closed / Closing`：新建队列在控制器补 status 之前是 `Unknown`，那不是冻结。

### 2.3 接口语义

`backend/api.go`

- `handleQueueState`：白名单 + 实时 Get（404）+ 语义化事件文案。
- `handleEvict`：任务不存在 404；两种作业的 Pod 标签分别查（label selector 不支持 OR）；
  没有 Pod 可删 409 且不记事件。
- `handlePriority`：任务不存在 404；只对 `VolcanoJob` 改 `priorityClassName`，
  PodGroup 优先级对所有作业都改（真正决定排序的是 `podgroup.spec.priority`）；
  作业还没有 PodGroup 时返回 200 但带 `note` 说明「下次调度才生效」。
- 新增 `handleQueueCreate` / `handleQueueCapability` / `handleSubmitJob` / `handleWorkloads`。
  中文部门名写 annotation（label 值必须 ASCII，真 apiserver 会拒绝）。

### 2.4 事件时间线

`backend/events.go`

- 倒序插入代替头插；`list()` 返回副本（避免调用方改动内部切片）。
- 零值时间不再进入时间线；队列事件按「状态 / 分配量」分开表述。

---

## 3. 报告没提、但同源的一个 P0

`kueue-infer-4p` 的 PodGroup `spec.queue` 是 **`default`**：Kueue 准入流程里没有任何一步给 Pod
打 `volcano.sh/queue-name`，作业直接落进 Volcano 的默认队列，**部门配额对它完全失效**。
这与「Kueue 管准入、Volcano 管配额」的分工是冲突的。

控制台里这条已经显式暴露成告警（而不是一个 UI 标签）：

```
系统默认队列占用 8 张卡：有工作负载没绑定部门队列（Kueue 准入的 Pod 需带 volcano.sh/queue-name 注解），部门配额对它们不生效
```

根治要在 Kueue 的 `LocalQueue → ClusterQueue` 映射与 Pod 模板注解上做（`deploy/kueue/` 里补
`volcano.sh/queue-name`），属于部署侧改动，不在本次控制台修复范围内，已在文档里标注。

---

## 4. 验证

### 4.1 本机自测（fake apiserver，不需要集群）

新增两条用例，`go test ./...` 全绿：

- `TestLocalKueueJobModeledAsTask`：灌入与真集群同构的对象（batch Job + `podgroup-<uid>` +
  4 个只带 `job-name` 标签的 Pod + v1beta2 Workload），断言
  任务名是 `kueue-infer-4p`、`4 Pod × 2 卡 = 8 卡`、`running=4`、2 个绑定节点，
  且**任务页在跑卡数之和 == 节点页已用卡数**；PodGroup 不得单独出现在任务列表里。
  Workload 必须读到 1 条且 `apiVersion=v1beta2`（fake client 只注册 v1beta2，
  一旦代码把版本写死回 v1beta1，这条用例立刻红）。
- `TestLocalAPISemantics`：非法 state → 400、不存在队列 → 404、不存在作业 evict/priority → 404、
  suspend 作业 evict → 409、`?queue=` 过滤生效、`limit=-5` → 400、列表与详情字段一致、
  事件严格按时间倒序且无零值时间、新建队列/改配额/提交任务的 200/400/404/409 分支。

### 4.2 真集群复测（同一套 k3s + Volcano 1.12）

| 检查 | 结果 |
| --- | --- |
| `/api/jobs` | `kueue-infer-4p`：`Job / default / 8 卡 = 4 Pod × 2 卡 / running 4 / nodes [work02, work01]` |
| `kueue-overquota` | `Pending`，原因 `suspend`（Kueue 准入等待），需求 16 卡不混进已用 |
| `/api/workloads` | 2 条，`apiVersion=v1beta2`，`cq-gpu-platform`、`gpuAllocated 8`、`quotaReserved/admitted` 与 Kueue 一致 |
| `/api/overview` | `gpu 24 / used 8 / free 16`，与节点页 4+4 一致；`borrowed 0`（不再把 default 的 8 卡算成借用） |
| 非法 state | 400 `非法队列状态 "Bogus"：只接受 Open / Closed / Closing` |
| 不存在对象 | 队列/作业 evict/priority 全部 404 |
| 无 Pod 可驱逐 | 409 + 明确原因，事件流不再出现假成功 |
| 新建队列 + 提交作业 | `dept-e`（4/2）创建成功；6 卡作业 → `Pending / 配额不足`；2 卡作业 → `Running / 已调度`（字段与节点绑定全部正确） |
| 置顶 | `podgroup/verify-quota-...spec.priority=100000` 写入生效 |
| 事件时间线 | 严格倒序（18:01:16 → 18:00:22 …），无 `1/1/1` |

复测用的 `verify-*` 作业、`dept-e` 队列与残留 Pod 已全部清理，集群回到
「4 个部门队列 + default + root、24 卡、8 卡被 kueue-infer-4p 占用」的基线。

---

## 5. 仍然存在的限制（不粉饰）

- **H（zoneaware）与 I（TDM）仍无实机证据**，原因不变：没有 Docker 构建 scheduler 镜像；
  TDM 的时间窗会和演示时刻冲突。控制台对这两块只能显示节点标签与打分输入，不能证明调度结果。
- **Kueue 作业没有落在部门队列**（第 3 节），这是部署侧缺陷，控制台只负责把它喊出来。
- 事件流是「进程内 + k8s Event 合并」，控制台重启会丢 console-diff 历史（k8s Event 会重新并入）。
- 没有鉴权：控制台能直接冻结队列、改配额、提交/驱逐作业。演示环境可接受，
  上生产必须在前面加一层鉴权与审计。