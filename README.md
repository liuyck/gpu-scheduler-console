# 算力池调度控制台 · 项目设计说明

这套东西要回答的问题只有一个：原型上那些数字，在真实集群里到底从哪来、凭什么。所以交付物不是"照着原型画的页面"，而是一个**零侵入的观察者**——它不改集群对象，每 2 秒读一次 apiserver，页面上每一格都能用 kubectl 当场对上。

线上入口：`http://180.184.175.138:8080/`。集群是同一台云主机上的 k3s 三节点，24 张假加速卡，Volcano v1.12.0 负责放置、Kueue v0.21.1 负责准入。

## 1. 环境：一台云主机上的三节点 k3s 与 24 张假卡

| 组件 | 版本 | 说明 |
|---|---|---|
| K8s | k3s `v1.37.3+k3s1` | 1 server + 2 agent，containerd 2.3.7 |
| 调度器 | Volcano `v1.12.0` | 自建镜像 `172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware2`，tiers 里带 `zoneaware` 插件 |
| 准入层 | Kueue `v0.21.1` | CRD 只 served `v1beta2`，写 `v1beta1` 会 List 失败 |
| 加速卡 | 24 张假卡 | 每节点 8 张 `nvidia.com/gpu`，由自写 device plugin 注册 |
| 队列 | `dept-a/b/c/d` | 配额 8/4/6/4，合计 22，集群 24 卡，**留 2 卡应急余量** |

节点标签按题目要求铺开：`gpu-node-01`（az1 / rdma / 兼 control-plane）、`gpu-node-02`（az1 / rdma / gpu-type=a100）、`gpu-node-03`（az2 / tcp / gpu-type=t4），三台的 `instance-type` 都是 `Ascend-910B-64G`。

四个队列在集群里各对应三个对象：`ClusterQueue cq-dept-x`（配额真身）、`LocalQueue lq-dept-x`（命名空间入口）、Volcano `Queue dept-x`（影子对象，只写 `weight` / `reclaimable`）。

> 现状提示：设计基线是 8/4/6/4、Σ=22；集群当前的 `cq-dept-c` 读数是 8（演示借用时放宽过），Σ=24 已经不留余量，改回 6 只需重新 apply `deploy/kueue/10-resource-flavor-and-cq.yaml`。

**假卡为什么走 Device Plugin，而不是别的路子**：直接在 Node 上改 `status.allocatable` 会被 kubelet 下一轮上报覆盖，卡数就"漂移"了——这正好撞上模块 A 的红线。自写一个 DaemonSet，用 Device Plugin 协议向 kubelet 注册 8 个 `nvidia.com/gpu`，kubelet 自己把资源写进 Node 状态，数量稳定，Pod 也能真正拿到"卡"并在里面跑起来。代价是必须有一个能被 kubelet 拉起的镜像；服务器上没有 Docker，最后把 Go 单文件二进制切 11 片塞进 ConfigMap，initContainer 拼回再启动。

另外两个环境坑记在这：kubeconfig 里的证书 SAN 只有 `127.0.0.1`，远程连要加 `tls-server-name`；Volcano 的 `spec.guarantee` 是对象不是平铺 ResourceList，写错会静默不生效。

## 2. 架构：准入与放置分两层

```
业务作业(batch/v1 Job + PodGroup)
        │
        ├── Kueue：能不能进（ClusterQueue.nominalQuota / cohort 借用 / 冻结 / 抢占）
        │      └─ 通过 → Job.suspend=false，Pod 才被创建
        │
        └── Volcano：落到哪（gang / proportion / predicates / zoneaware 打分 / TDM 时间窗）
               └─ 通过 → Pod 绑定节点，kubelet 拉起容器
```

资源账本只有一处权威：**配额写在 Kueue 的 `ClusterQueue.nominalQuota`**，Volcano 的 Queue 只留 `weight` 与 `reclaimable`，不写 `capability`。原因是 Volcano 不理解 Kueue 的 cohort 借用语义，一旦给它写上限，已准入的作业会在落地上被自己的 Queue 卡死——这在第二轮联调里真实发生过。

控制台侧的数据流：`kube.go` 每 2 秒拉一次 nodes / pods / ClusterQueue / Volcano Queue / batch Job / PodGroup / Workload，得到一份快照；`reason.go` 把每个作业折成一个原因码（12 个码收敛成页面 8 类），`events.go` 对前后快照做 diff 生成调度事件，`audit.go` 记录人对控制台做的写操作。前端 `index.html` 一行不改，`live.js` 覆盖原型的 `NODES/QUEUES/JOBS/EVENTS` 四个数组再调原型自己的 `render*()` 重画。

「操作记录」与「调度事件」是两条独立时间线：前者是人做过什么（冻结、改配额、置顶、驱逐），后者是集群发生了什么（准入、落地、回收、配额不足）。混在一起会让"我点了驱逐"和"集群把我挤掉了"看起来是同一类事。

## 3. 原型诊断：哪些数字在真实系统里根本拿不到

这一节是评审最容易追问的地方，结论是"能给的都给真值，给不了的删掉，推导值必须标明推导"。

| 原型里的东西 | 真实情况 | 处理 |
|---|---|---|
| 卡位 `reserved`（gang 待满足的预留位） | 不存在。gang 判定在作业级，`minMember` 不满足时整组 Pending，节点上不会留下任何占坑痕迹 | 只画 `used / free` 两态，gang 进度放进任务详情（minMember / 已绑定 Pod 数） |
| 卡位 `fault`（单卡故障） | K8s 只知道节点 Ready/NotReady；单卡健康要靠厂商健康检查上报自定义 condition，假 device plugin 从不上报 | 2026-12-16 起整块删除，红格既不反映事实，还让"已分配 N/8"漏数 |
| 队列"借出 N 张" | Volcano 没有 lend/borrow 字段，只有 `allocated` 与 `deserved`，且 v1.12 只回写 `root` 的 deserved，叶子队列常年为空 | 表头从「借出」改成「可借出」，值取 `max(cap − used, 0)`，并标注是推导值 |
| 队列"借用 N 张" | 借用真实存在，但归属换了层（Kueue cohort 借入的卡记在本队列名下） | `borrow = max(used − cap, 0)`，占用条上这一段画斜纹 |

连"卡位 #N"也不是编的：kubelet 的 PodResources API 会返回每个 Pod 拿到哪几个 deviceID，`fake-gpu` 每 5 秒把结果写进节点注解 `gpu-pool.fake/alloc`，控制台按 deviceID 落位。所以卡位号可能不连续——真实集群本来也不保证从 #1 开始。

由此定下三条铁律：不显示拿不到的数字；不为好看编状态；每个告警都能下钻到证据（`Queue.status` / `PodGroup.conditions` / `Node.allocatable` 三者之一）。

## 4. 关键设计决策

| 决策 | 选择 | 为什么不是另一条路 |
|---|---|---|
| 控制台形态 | 独立 Go 进程 + 一份 kubeconfig | 做成 Operator 就得往集群里装东西，评审时说不清"这些数字是集群本来就有，还是你的 Operator 生成的" |
| 集群形态 | 真 k3s 三节点 | 服务器上有既有 k3s 但没 Docker/Go/git，`make up`（kind）跑不起来；真集群还能暴露假卡、SAN、版本差异这些真问题 |
| 配额落点 | 只写 Kueue `nominalQuota` | 两边都写会双记；Volcano `capability` 不认 cohort 借用，会挡死已准入作业 |
| 跨队列回收 | `reclaimWithinCohort=Any`，不设 `borrowingLimit` | 加 `borrowingLimit` 会让"借入以集群上限为准"变成"以某个人为上限"，演示 D 段借不满 |
| 手动驱逐 | `Job.suspend=true` + `Workload.spec.active=false` | 只挂 suspend 的话，Kueue 立刻重新准入，Pod 又被重建——用户看到"驱逐没生效" |
| 准入超时 | `waitForPodsReady{timeout:3m, blockAdmission:false, recoveryTimeout:0s}` | `blockAdmission:true` 会让一个卡在 gang 的作业把整条队列堵死 |
| 失败额度 | `backoffLimit: 20`（原 0） | 0 意味着抢占/越窗一次就终态，演示时作业"莫名其妙就 Failed" |
| 潮汐范围 | 只动 `network.class=tcp` 的 `gpu-node-03` | 动 az1 整组会在窗口外把整个环境打瘫（早期 demo 就这么干过） |
| 调度器插件 | 只装 `tdm`，**不装 `shuffle`**；越窗驱逐由控制台执行 | tdm 的 `VictimTasksFn` 只报候选，执行删除的只有 `shuffle`（v1.12.0 里 `ssn.VictimTasks()` 的唯一调用者）；但 shuffle 每次 `Evict` 都可能撞 `panic: resource is not sufficient`（实测三次崩两次，调度器 CrashLoop 一轮）。所以 `backend/tidewatch.go` 自己每 10 秒扫一次，窗口外删 revocable 节点上的 preemptable Pod |

## 5. 模块 A–J：实现、证据、边界

| 模块 | 做法 | 证据 | 已知边界 |
|---|---|---|---|
| A 环境 | 3 节点 × 8 假卡，device plugin 注册 | 控制台读数 24 张、`kubectl get node` 一致，任务真实 Running | 假卡无算力，只有资源语义 |
| B 调度器 | Pod 指定 `schedulerName: volcano` | `kubectl get pods` 的 SCHEDULER 列全为 volcano，调度器日志有 allocate | — |
| C 硬配额 | 4 个 ClusterQueue，配额 8/4/6/4 | 超额作业进 Pending、原因码 `quota`，其他队列照跑 | 配额在 Kueue 层，Volcano 侧无上限 |
| D 借用回收 | cohort + `reclaimWithinCohort=Any` | dept-b 借入 4 卡跑起来；dept-a 提交后 dept-b 被回收，`lender` 作业重新 Running | Volcano 不记录"谁借给谁"，只能给余量 |
| E gang | PodGroup `minMember` + gang 插件 | 22/24 占用时提 4 Pod 作业 → 4 个 Pod 全 Pending，PodGroup 条件写明 minMember 不满足 | gang 不要求卡物理连续 |
| F 排队原因 | `reason.go` 单一判定入口 | 四类原因各有独立证据链：配额缺口 / 亲和性 / gang / 队列冻结 | 亲和性只覆盖 nodeSelector / nodeAffinity 路径 |
| G 手动干预 | 置顶写 `Workload.spec.priority`，驱逐见上，冻结 patch `Queue.status.state` | 置顶后真发生一次抢占（6 卡作业被赶走）；冻结后提交被拒、已在跑的不受影响 | 冻结的拦截点在准入层 |
| H 自定义插件 | `zoneaware` 打分钩子：`topology.zone` + `network.class` 两个标签，annotation 声明偏好 | 四用例全过：偏好 az2 落 node-03、偏好不存在的 az9 仍能调度（只打分不过滤）、偏好 rdma 落 rdma 节点、nodeSelector 锁 az2 | 权重固定 100/100，未做多维打分 |
| I 潮汐 | TDM 窗口写进调度器配置，只对 tcp 节点生效；提交侧 `volcano.sh/preemptable` 标记潮汐负载；越窗驱逐由控制台 `tidewatch` 每 10 秒执行 | 窗口外：`current time beyond revocable zone`；窗口内潮汐 Pod 正常落地；窗口内普通 Pod：`not allow to dispatch to revocable node` | 关窗后首轮扫描即删 Pod（≤10s），作业回 Pending；窗口重开自动恢复 Running；全程不触发 Volcano shuffle，调度器不重启 |
| J Kueue × Volcano | 准入与放置分层 | 见下节三个问题的实测结论 | 非生产可用 |

模块 J 的三个问题，实测结论：

1. **Kueue 准入通过但 Volcano 因 gang 放不下**：Pod 会创建出来并停在 Pending，PodGroup 给出 `Unschedulable`；Kueue 的配额**会被占用**，因为配额在准入时就扣了。靠 `waitForPodsReady(3m)` 兜底：超时撤准入、Job 回到 suspend、配额退回。
2. **配额扣了但 Pod 没起来会不会泄漏**：会，但可回收。回收路径就是上面那条超时退回；`blockAdmission:false` 保证退回期间队列不被堵死，`requeue` backoff 10s→120s 避免反复准入又反复退回。
3. **两边都有队列**：命名上 Volcano Queue 与 LocalQueue 同名（`dept-a` 与 `lq-dept-a`），对应同一个 ClusterQueue `cq-dept-a`，但**只有 Kueue 的配额算数**；优先级上以 `Workload.spec.priority` 为准，PodGroup 的 `priorityClassName` 只是提交侧的声明，两者冲突时页面显示前者。

## 6. 潮汐调度：讲清"切换时正在跑的实例"怎么处理

窗口写在 Volcano 调度器配置的 `tdm.revocable-zone.<zone>: "HH:MM-HH:MM"` 里，节点靠 `volcano.sh/revocable-zone` 标签加入借用区，任务靠 `volcano.sh/preemptable: "true"` 才有资格进去。语义是单向的：窗口内该节点只收潮汐负载，窗口外对所有人关闭。

正在跑的实例怎么办，分三种情况，不能一句"会被驱逐"带过：

| 情形 | 结果 |
|---|---|
| 窗口关闭，节点上有潮汐 Pod | 控制台 `backend/tidewatch.go` 每 10 秒扫一次，首轮即删：每轮最多 2 个、每个作业 1 个，删完由作业控制器重建，新 Pod 因窗口外停在 Pending |
| 窗口关闭，控制台没在跑 | 潮汐 Pod 继续跑完——驱逐由控制台执行，进程不在就只剩准入闸门（Volcano 的 `shuffle` 能自己驱逐，但会撞 `Resource.Sub` panic，已弃用，见第 4 节） |
| 非潮汐作业占着已关闭的节点 | 永远清不掉，只认 `volcano.sh/preemptable: "true"` 的 Pod |

这条边界是实测出来的，也写进了文档，避免现场被问"为什么 8 点过了机器还满着"。控制台在跑就不用人工干预；它不在时，要立刻腾空只能手工删 Pod，或提交一个需要卡的作业把它挤走。

## 7. 一键拉起、部署与复现

两条路径，按手上有没有集群选。

**有 Linux + Docker（kind 路线，从零起环境）**：

```bash
make up          # 起集群、装 Volcano/Kueue、投送假卡、编译并启动控制台
make demo        # 按 A~J 顺序跑演示（交互式，每段可停）
make down        # 销毁集群
```

不用 make 时等价于 `bash scripts/up.sh && bash scripts/demo.sh all && bash scripts/down.sh`；单段跑用 `bash scripts/demo.sh c`（配额）、`bash scripts/tdm.sh on`（潮汐）。

**有既有集群（云主机路线，只部署控制台本体）**：

```powershell
pwsh -File deploy/server/deploy-to-server.ps1 -Server 180.184.175.138 -Key C:\Users\24410\Downloads\gpu.pem
```

服务器上没有 Docker/Go/git，集群也已经存在，所以这条不走 `make up`。控制台由 systemd 托管（`gpu-console.service`），二进制在 `/opt/gpu-console/bin/console`，`web/` 是 `//go:embed`，改前端必须重编译再 `systemctl restart gpu-console`。完整步骤与踩坑见 `docs/08-cloud-deploy-guide.md`、`docs/09-deploy-issues.md`。

| 目的 | 命令 |
|---|---|
| 演示前清场 | `bash scripts/cleanup-demo.sh`（默认只体检，`--yes` 才真删） |
| 验证自定义插件 | `REG=172.31.11.166:5000 bash scheduler-plugin/zoneaware/test-h.sh` |
| 验证潮汐 | `bash scheduler-plugin/tdm/test-tdm.sh` |
| 无集群自测 | `go test ./...`（fake clientset，覆盖原因码、事件去误报、状态折叠） |

现场演示建议按这个顺序走，每条都能落到一个 kubectl：清场 → 看空账本 → 提交超额作业看 `quota` → 提交 4 Pod 作业看 `gang` → 打开潮汐设置把窗口挪到当前时刻 → 提交潮汐作业看它落到 tcp 节点 → 把窗口改回去看节点关闭。

逐文件的代码解析（数据流、判定顺序、每个函数在防什么）见 `docs/12-code-walkthrough.md`。

**目录结构**：

```
backend/                    Go 后端（单二进制，内嵌前端）
  kube.go                   客户端 + 快照采集（nodes/pods/queues/podgroups/batch jobs/workloads/clusterqueues）
  api.go                    视图模型 + 写接口（置顶/驱逐/冻结 + 新建队列/改配额/提交作业）
  reason.go                 12 个原因码的排队分类器（带证据链，含 Kueue 准入/落地区分与终态）
  events.go                 事件时间线（快照 diff + 原生 Event 归并）
  audit.go                  操作记录（环形缓冲 + JSON Lines 落盘 → GET /api/audit）
  tdm.go                    潮汐窗口读写（GET/POST /api/tdm，改配置 + 滚动重启调度器）
  webapi.go                 GET /api/web：把快照翻译成原型页面的字段形状
  web/index.html            原型页面（结构/配色/注释原样，仅加一行 <script src="/live.js">）
  web/live.js               数据层：轮询 /api/web → 覆盖原型数组 → 调原型 render* 重画
  web/audit.html            操作记录页（侧栏入口由 live.js 追加）
deploy/
  kind/cluster.yaml         1 control-plane + 3 worker，打 topology.zone / network.class 标签
  fake-gpu/                 假卡 device plugin（DaemonSet，每节点 8 卡）+ 节点注解账本 gpu-pool.fake/alloc
  volcano/                  调度器配置（zoneaware + tdm）+ PriorityClass
  kueue/                    ResourceFlavor / 4 个 ClusterQueue（配额真身）/ 4 个 LocalQueue / 演示作业
  queues.yaml               4 个 Volcano 部门队列（只留 weight/reclaimable）
  demo/  tdm/               A~J 各段清单、可撤销（preemptable）作业
  server/                   云主机部署脚本（deploy-to-server.ps1 / health-check.sh / push-image.sh）
scheduler-plugin/zoneaware/ 自定义 Volcano 插件（nodeOrderFn 打分）+ 构建与切换脚本
scripts/                    up.sh / down.sh / demo.sh / tdm.sh / cleanup-demo.sh / lib.sh
docs/                       分模块详档（架构、原型诊断、A~J、Kueue 与 TDM、运维、修复记录、踩坑）
Scheduler/                  原始作业包（index.html + README.md），只读参考
```

## 8. 已知限制

- 控制台的写接口**没有鉴权**（内网演示环境），暴露公网时必须在前面加一层。
- 手动驱逐只写「操作记录」，调度事件里看不到——因为驱逐走的是 `Workload.spec.active=false`，Kueue 记成 `Evicted(Deactivated)`，而事件链只认 `Preempted`。这是已知缺口，不是 bug 掩盖。
- TDM 不主动清场，理由见第 6 节。
- 队列"借出"是推导值，Volcano 不记录借用关系。
- 假卡只提供资源语义，不提供算力与健康状态。
- 集群是单机 k3s，没有高可用；控制台是单进程，重启期间页面不可用。

## 9. 结论

这套实现把原型上"看起来合理"的每个数字都追到了真实对象：配额来自 ClusterQueue，占用来自 Pod，卡位来自 deviceID，原因来自条件与事件的组合。期间删掉了三个原型里有、集群里没有的东西（reserved 卡位、fault 卡位、Pending 作业的抢占事件），因为保留它们只能靠编。

准入与放置分层的代价是排障链路变长——一个作业卡住可能卡在 Kueue 也可能卡在 Volcano；收益是每一步都有独立的、可验证的事实来源。这也是这个控制台存在的意义：它不生产状态，只把两层状态拼成一句人能读懂的话。