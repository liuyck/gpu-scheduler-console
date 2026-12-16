# GPU 算力池调度控制台（K8s + Volcano + Kueue）

把 `Scheduler.zip` 里的原型（index.html + README）做成**数据全部来自真实集群**的调度控制台：
Go 后端每 2 秒抓一次 K8s/Volcano 状态，前端只渲染后端给的数字；**原型 index.html 一行没改**。

> **实际在跑的环境不是 kind**：控制台已经部署到一台云主机的既有 k3s 集群（3 节点 × 8 张假卡、Volcano
> v1.12.0、Kueue v0.21.1），`http://180.184.175.138:8080/` 直接可访问。真实拓扑与版本基线见
> `docs/01-architecture.md` §2，部署过程见 `docs/08`，踩坑见 `docs/09`。
> 下面 `make up` 是给**没有现成集群**的人准备的一键复现路径。

配套一套可复现的演示环境：kind 起 3 个 worker + 自研假 GPU device plugin（每台 8 卡）+ Volcano（含自研
`zoneaware` 调度插件）+ Kueue，跑完 `Scheduler/README.md`（原型）里的 A~J 十个模块。

---

## 1. 一分钟上手

前置：Linux/macOS + Docker + kind + kubectl + helm + go 1.22+（Windows 用 WSL2 亦可）。

```bash
make up          # 起集群、装组件、编译并启动控制台（首次约 6~10 分钟）
# 浏览器打开 http://127.0.0.1:8080/
make demo        # 按 A~J 顺序跑演示（交互式，每段可停）
make down        # 销毁集群
```

不想用 make：

```bash
bash scripts/up.sh && bash scripts/demo.sh all && bash scripts/down.sh
```

单独跑某一段：`bash scripts/demo.sh c`（c=配额）、`bash scripts/tdm.sh on`（TDM 借出）、`bash scripts/demo.sh status`。

---

## 2. 目录

```
backend/                    Go 后端（单二进制，内嵌前端）
  kube.go                   客户端 + 快照采集（nodes/pods/queues/vcjobs/podgroups/batch jobs/workloads/clusterqueues）
  api.go                    视图模型 + HTTP handler（置顶/驱逐/冻结 + 新建队列/改配额/提交作业；提交=PodGroup+batch Job）
  reason.go                 12 个原因码的排队分类器（带证据链，含 Kueue 准入/落地区分与终态）
  events.go                 事件时间线（快照 diff + 原生 Event 归并）
  audit.go                  操作记录（人做了什么）：环形缓冲 + JSON Lines 落盘 → GET /api/audit
  webapi.go                 GET /api/web：把快照翻译成原型页面的字段形状
  static.go                 静态服务：页面与 live.js 原样出去（已并入 main.go）
  web/index.html            原型页面（结构/配色/注释原样；仅两处改动：<title> 去掉「· 原型」、末尾加一行 <script src="/live.js">）
  web/audit.html            操作记录页（独立页面，不入原型五页；侧栏入口由 live.js append）
  web/live.js               数据层：轮询 /api/web → 覆盖原型数组 → 调原型 render* 重画
deploy/
  kind/cluster.yaml         1 control-plane + 3 worker，打 topology.zone / network.class 标签
  fake-gpu/                 假加速卡 device plugin（DaemonSet，每节点 8 个 nvidia.com/gpu），
                            同时把 kubelet PodResources 的分配账本写成节点注解 gpu-pool.fake/alloc
  volcano/                  scheduler 配置（含 zoneaware + tdm）+ PriorityClass
  kueue/                    ResourceFlavor / 4 个 ClusterQueue（配额真身）/ 4 个 LocalQueue / 演示作业
  queues.yaml               4 个 Volcano 部门队列（只留 weight/reclaimable，配额只在 Kueue）
  demo/                     A~J 各段用的作业清单
  tdm/                      可撤销（preemptable）训练作业
scheduler-plugin/zoneaware/ 自定义 Volcano 插件（nodeOrderFn 打分）+ 构建脚本 + Dockerfile
scripts/                    up.sh / down.sh / demo.sh / tdm.sh / lib.sh
docs/                       设计文档（架构、原型诊断、A~J 逐模块、Kueue 与 TDM、运维手册、评审修复记录、云部署手册与踩坑）
Scheduler/                  原始作业包（index.html + README.md），只读参考
```

---

## 3. A~J 怎么被覆盖的

| 模块 | 要求 | 实现位置 | 一键验证 |
|---|---|---|---|
| A | ≥2 工作节点、加速卡、任务真跑、数量不漂移 | kind 3 worker + `deploy/fake-gpu`（device plugin 注册 8 卡/节点） | `demo.sh a` |
| B | 业务负载由 Volcano 而非默认调度器调度 | 所有作业 `schedulerName: volcano`，Pod 由 PodGroup 承载 gang | `demo.sh b` |
| C | 4 队列 8/4/6/4（Σ=22，集群 24 卡，留 2 卡余量），超额由 Kueue 准入拦（`nominalQuota`） | `deploy/kueue/10-resource-flavor-and-cq.yaml` + `deploy/queues.yaml` | `demo.sh c` |
| D | 借用与回收完整往返 | `demo/06-d-borrow-base.yaml`（借满 24 卡）→ `demo/07-reclaim.yaml`（触发 reclaim） | `demo.sh d` |
| E | minMember=4 仅 2 卡空闲时全 Pending | `demo/09-fill-22.yaml` + `demo/03-gang-pending.yaml` | `demo.sh e` |
| F | 4 类排队原因区分 | `backend/reason.go` + 控制台任务「任务详情」弹窗（附证据） | `demo.sh f` |
| G | 置顶 / 驱逐 / 冻结真实生效 | `backend/api.go` 三个写接口，直接 patch PodGroup / 删 Pod / patch Queue | `demo.sh g` |
| H | 自定义插件一个打分钩子生效（✅ 2026-12-16 真集群四用例通过） | `scheduler-plugin/zoneaware`（zone 70 + network 30，可撤销节点 -50）；提交表单把「偏好」（只写注解、走打分）与「硬约束」（`nodeSelector`）拆成两栏 | `REG=172.31.11.166:5000 bash scheduler-plugin/zoneaware/test-h.sh` |
| I | TDM 白天推理优先 / 夜间训练优先 | `deploy/volcano/scheduler-configmap.yaml` 的 tdm 段 + `scripts/tdm.sh` | `bash scripts/tdm.sh on/close/off` |
| J | Kueue + Volcano 共存，准入与放置分离 | `deploy/kueue/*`：Kueue 管准入，Pod 交给 `schedulerName: volcano` | `demo.sh j` |

实现细节与每段的预期输出见 `docs/03-modules-a-to-j.md`。

---

## 4. 三个关键设计（面试重点）

1. **加速卡怎么伪造**：不用 `patch node.status`（kubelet 每 10s 上报会覆盖，卡数会漂移，正是作业里
   「数量不漂移」要考的点），而是写了一个最小 device plugin：向 kubelet 的 `Registration` 服务注册
   `nvidia.com/gpu`，`ListAndWatch` 回复 8 个 healthy device，`Allocate` 返回空设备列表。kubelet 认账后
   把卡数写进 `node.status.allocatable`，从此**调度器看到的是真资源**，Pod 也能真的起来（容器不需要 GPU 设备文件）。
2. **自定义插件必须编译进 scheduler**：Volcano 的插件表是 `pkg/scheduler/plugins/factory.go` 里编译期
   `RegisterPluginBuilder` 注册的，且 volcano 依赖 `k8s.io/kubernetes` 的 staging 包（`v0.0.0`），
   **无法作为独立 module 引入**。所以 `scheduler-plugin/zoneaware/build.sh` 的做法是：拉对应版本源码 →
   注入插件目录 → 幂等 patch factory.go → 编译 → 覆盖官方镜像里的 `/vc-scheduler`。
3. **准入与放置分离**：Kueue 只在「准入时刻」算账（ClusterQueue 配额），Volcano 在「放置时刻」算账
   （PodGroup gang + 节点空闲卡）。作业被 Kueue 准入不代表能跑起来——Pod 创建后可能长期 Pending；
   反过来，Volcano 队列满了 Kueue 也不会知道。两者的错位、以及在什么场景该用谁，见
   `docs/04-kueue-and-tdm.md`。

**页面与数据的分界**：`backend/web/index.html` 就是原型的 `index.html`——结构、布局、配色、注释全是原型原样，
改动只有两处：`<title>` 去掉「· 原型」（线上这页就是控制台），以及在原型自己的脚本之后加一行
`<script src="/live.js"></script>`。后端不改写任何 HTML，`go:embed` 打包进去原样发出。
`live.js` 轮询 `GET /api/web`，整体替换原型用 `var` 声明的 `NODES/QUEUES/JOBS/EVENTS`，再调原型自己的
`renderBars/renderQueues/renderJobs/renderNodes/renderTimeline` 重画，并把原型里 `alert('原型示意：…')`
的占位按钮接到真实接口上。后端 `webapi.go` 负责把集群快照翻译成原型自己的字段形状，页面不需要知道
K8s 对象长什么样。细节见 `docs/01-architecture.md` §9。

**操作记录是另一条线**：原型「调度事件」只放 **PodGroup 层**的事实（PodGroup 相位变化 / PodGroup 被抢占回收 /
PodGroup 的 k8s 原生 Event / gang 无法满足的结论）。Job 与 Pod 的状态变化（Completed、Failed、Pod 绑定到节点、
容器启停）都不进这条时间线——作业行已有状态与原因，Pod 流水属于 `kubectl describe`。
每条 PodGroup 事件都写清**落在哪几张卡位**并带卡数：`at6 绑定至 gpu-node-01 卡位 #1、#3-#4、gpu-node-02 卡位 #6，占用 4 张卡`；整组结束时用上一次的真实卡位写回收：`at7 整组结束，回收 2 张卡（原占 gpu-node-02 卡位 #1-#2）`。卡位号来自节点注解 `gpu-pool.fake/alloc` 里 kubelet 认账的 deviceID，与页面卡位图同源。注解还没回写时**不猜格号**，先发一条只带节点和卡数的落地事件（`at11 绑定至 gpu-node-01、gpu-node-02，占用 2 张卡`），真值到齐后再补一条 `at11 卡位落定：gpu-node-01 卡位 #1、gpu-node-02 卡位 #6，占用 2 张卡`。
节点卡位变化、队列数字跳动同样不进：节点看「节点与卡位」页，队列动作看「操作记录」。
控制台上的动作（冻结、改配额、提交、置顶、驱逐）不进事件流，改记到 `audit.go`，由独立页面
`/audit.html`（接口 `GET /api/audit`）查看，同时以 JSON Lines 追加到 `-audit-log` 指定的文件。
分开的直接原因：一次冻结原来会出现两条事件（动作一条、下一轮快照 diff 一条），看着像点了两下。

---

## 5. 环境与限制（如实说明）

- **已经在真集群上实机验证过**：用一台真实的 k3s 三节点集群（3 × 2C/8G，原生 0 张卡）装了 Volcano
  1.12.0、投送 24 张假 `nvidia.com/gpu`，把 A/B/C/D/E/F/G/J 逐段跑通，并抓到 4 个只在真 apiserver 面前
  才会暴露的 bug（label 中文取值、`deserved` 在 `spec` 且叶子队列不回写、队列关闭从 `spec.state`
  搬到 `status.state`、`spec.guarantee` 的嵌套写法）。完整记录见 **`docs/06-live-cluster-verification.md`**。
  注：`spec.guarantee` 最终没有进设计——配额只保留一个数字，改造后它是 Kueue 的 `nominalQuota`，
  Volcano 队列不写 `capability`（它不理解 cohort 借用，会挡死已准入作业），见 `docs/01` §4。
  本轮按「Kueue 管准入、Volcano 管落地」重构后，提交链路已在真集群复测：控制台提交 → Workload
  `RESERVED IN cq-dept-b` → Job resumed → PodGroup `Running` → Pod Running；超额作业走 cohort 借用。
- **两个模块只在设计层面成立、没有实机证据**：H（`zoneaware` 需要自建 scheduler 镜像，验证环境没有
  Docker/镜像仓库）和 I（TDM，启用时的时间窗会与演示时刻冲突，会把 az1 两台直接关掉）。
  这两块有代码、有构建脚本、有本地逻辑自测，但汇报时不应说成"已验证"。
- 本机（Windows，无 Docker、未启用虚拟化）起不了 kind，因此**集群侧一键复现**仍需在 Linux 机器上
  `make up`；真集群复现步骤见 `docs/06` 第 6 节（含 `tls-server-name` 绕过证书 SAN 不匹配的写法、
  无 Docker 时用 ConfigMap 分片投送 device plugin 二进制的做法）。
- **本机自测（不需要集群、不需要 Docker）**：`make check` 会跑 `backend/localtest_test.go`——用 client-go
  的 fake apiserver 把 `deploy/` 里的真实清单灌进去，再跑真实后端（真实 YAML 解析 → 真实快照聚合 →
  真实 HTTP 路由 → 真实原因分类器），断言「4 台节点 / 24 卡 / 已用 22 卡 / 4 队列配额 8·4·6·4 /
  12 个原因码中可触达的各类各自命中 / 全部接口 200」，并把一份真实响应落到 `_build/local-test/overview.json`。
  这条自测抓出过两个真 bug：Queue 的 `capability/allocated/deserved` 之前用 `unstructured.NestedInt64`
  直读（apiserver 存的是 Quantity 字符串，真集群里静默读成 0）；`explain()` 把"冻结"判定放在"已调度"
  之前，导致冻结队列里已运行的任务被标成"队列冻结"，与"冻结不影响已运行任务"自相矛盾。
  它验证的是**控制台这一侧**的代码，不能替代集群侧实测。
- 版本锁定：Volcano `v1.12.0`（源码 + 镜像 + chart 三者对齐），Kueue 清单按 **`v1beta2`** 写
  （版本线：`v1beta2` 自 v0.16 起作为存储版本，v0.20 停止 serving `v1beta1`，v0.21 移除；
  本项目集群 v0.21.1 只有 `v1beta2`。老集群若只有 `v1beta1` 需回改，字段结构一致），
  K8s 由 kind 决定（1.31）。插件与 scheduler 版本强耦合，升级要走 `VOLCANO_VERSION=x.y.z make plugin` 重新编译验证。

---

## 5.1 云服务器部署（控制台接入既有 k3s 集群）

控制台已部署到 `180.184.175.138`（k3s 3 节点 / 24 张假卡 / Volcano 1.12.0 / Kueue 0.21.1），
入口 `http://180.184.175.138:8080/`，systemd 托管，二进制 `/opt/gpu-console/bin/console`。
这条路不走 `make up`（目标机没有 docker/go，且集群已存在），只部署控制台本体：

```powershell
pwsh -File deploy/server/deploy-to-server.ps1 -Server 180.184.175.138 -Key C:\Users\24410\Downloads\gpu.pem
```

完整步骤、验证清单、运维命令见 **`docs/08-cloud-deploy-guide.md`**，部署期踩坑记录见 **`docs/09-deploy-issues.md`**，
调度语义与判断依据类踩坑（含「插件明明在跑却被判成不存在」「minResources 带 GPU 被 proportion 拦」）见 **`docs/10-recent-pitfalls.md`**。
目标机的 docker / go / git / kind 已补齐（docker 29.10.2、go 1.23.4、kind 0.31.0，含 `FORWARD` 策略修复），
细节见手册 §9，可以直接在服务器上编译后端或构建 `zoneaware` 调度器镜像。
另有一个内网私有镜像仓库 `172.31.11.166:5000`（无鉴权 HTTP，三节点已信任，`deploy/server/push-image.sh` 一键推送），
见手册 §10。

**模块 H 已在真集群上线**：`volcano-scheduler` 跑自建镜像
`172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware2`，`zoneaware` 插件权重 70/30。
最近一次复核（2026-12-16，三节点 `gpu-node-01/02=az1·rdma`、`gpu-node-03=az2·tcp`）：
四用例全过 —— 偏好 az2 落 `gpu-node-03`、偏好不存在的 `az9` 仍能调度（证明只打分不过滤）、
偏好 rdma 落 rdma 节点、`nodeSelector` 锁 az2 落 `gpu-node-03`。
一键体检：`sudo bash deploy/server/health-check.sh`；打分验证：`bash scheduler-plugin/zoneaware/test-h.sh`。

---


## 6. 第三方评审报告的 15 项缺陷与修复

一份独立用户视角的测试报告（`算力池调度控制台-用户测试报告.md`）指出「集群侧是真的，任务侧是错的」。
结论成立，已全部修掉，逐条对照见 **`docs/07-review-fixes.md`**。根因是三层的同一个缺口：

1. 只加载 `VolcanoJob` 与 `PodGroup`，**从未加载 `batch/v1 Job`** → Kueue 准入的作业没有宿主记录，
   其 PodGroup（名 `podgroup-<uid>`）被当成独立任务输出，出现 UUID 名 / `replicas=0` / `pending=-3` / 0 卡；
2. 字段靠 Pod 标签单路归属，Kueue 的 Pod 只有 `job-name` 标签 → 全部绑不上；
3. `gvrWorkload` 写死 `v1beta1`，真集群只 served `v1beta2` → Workload 静默为空。

修复后：任务 = 宿主作业（VolcanoJob / batch Job），PodGroup 只提供 gang 与优先级；
`replicas / gpuPerPod / gpuTotal / nodes / pending` 全部从 Pod 实算；队列状态、驱逐、置顶、配额改动
按 400/404/409 语义返回；事件按时间倒序且不再出现零值时间；Kueue Workload 有独立面板；
原型里的「新建队列 / 提交任务 / 改配额」入口恢复并接真实写接口。

顺带发现的部署侧问题（不属于控制台）：Kueue 准入的 Pod 没有带队列信息，作业落进 Volcano 的 `default`
队列，**部门配额对它完全失效**。改造后控制台提交时直接把队列写进 PodGroup，`default`/`root` 不再参与业务，
队列视图也只展示 `dept-a/b/c/d`。

## 7. 第二轮测试（真实任务）的 14 项缺陷

`算力池调度控制台-测试用例记录（真实任务）.md`（TC-01 ~ TC-20）里 D1 ~ D14 的定性、修复与实机验证
见 **`docs/10-third-round-fixes.md`**。要点：

- 9 条是真 bug（终态作业被误报「资源等待」、事件英文原文 / 重复 / 缺因果、Workload 与 KPI 同名不同义等），已修；
- D1「capability 是硬上限」是**界面文案错**，Volcano 的 proportion 不拦超配作业：改正文案，并在提交口按 capability 做 409 前置校验；
- D2「置顶不触发抢占」是**用例不可能通过**：置顶只改排队顺序与抢占资格，接口改为回显缺口与可抢占/可回收卡数；
- D3「回收打散 gang」根因在 Volcano（preempt 以 Pod 为单位），控制台只如实解释、不掩盖；
- 报告漏掉的一条更严重：**Σcapability > 总卡数时界面无告警**，现已写入 `warnings` 并常驻告警条。

---

## 8. 常见问题

- **控制台打开是空白/接口 503**：`.run/console.log` 看后端有没有拿到快照；`kubectl get nodes` 是否可用。
- **节点没有 nvidia.com/gpu**：`kubectl -n kube-system logs ds/fake-gpu-plugin`，确认挂了
  `/var/lib/kubelet/device-plugins` 且 kubelet 未开启 `DevicePlugins=false`。
- **卡位从 #1 连续亮**：节点注解 `gpu-pool.fake/alloc` 没写进来（缺 RBAC、缺 `NODE_NAME`、
  没挂 `/var/lib/kubelet/pod-resources`），控制台退回顺序填充；排查见 `docs/05`。
- **卡位上没有"故障"色**：卡位只有 used / free 两态。早期用 `gpu-pool.fake/unhealthy` 注解模拟过单卡故障（红一格），
  但假 device plugin 从没真报 `Unhealthy`、调度照常分 Pod，红格既不反映事实又让「已分配 N/8」漏数，2026-12-16 已整体删除；
  残留注解被忽略。取舍见 `docs/10`「故障卡标记：做了又删」。
- **调度器起不来说 plugin not found**：用了官方 scheduler 镜像。必须 `make plugin` 后用
  `gpu-console/volcano-scheduler:v1.12.0-zoneaware` 覆盖 deployment 镜像（`up.sh` 会自动做）。
- 更多见 `docs/05-runbook.md`。