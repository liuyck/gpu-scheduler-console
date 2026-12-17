# 10. 最近的坑与处理（2026-12-15 ~ 12-16）

这段时间的问题集中在两类：**调度语义被误读**、**判断依据找错层**。每条都按「现象 → 根因 → 处理 → 怎么验证」记录，方便复现和交接。

| # | 坑 | 一句话结论 |
|---|---|---|
| 1 | 断言「项目没有自研调度插件」 | 仓库里就有 `scheduler-plugin/zoneaware`，且线上正在跑 |
| 2 | 页面找不到「偏好设置」 | 控制台把软偏好和硬约束写进同一个 `zone` 字段，`nodeSelector` 先砍候选 |
| 3 | 探针一提交就 Pending | 探针带了 `PodGroup.minResources`，被 Volcano 的 proportion 判队列额度不足 |
| 4 | `minResources` 里带 GPU 必卡 | proportion 把它当入队额度，跟 weight 份额比，和 Kueue 配额打架 |
| 5 | 「钩子没生效」 | 日志轮转太快，事后 `--tail` 只能看到几分钟，得当场触发一次分配 |
| 6 | `test-h.sh` 跑出来全错 | 脚本写死旧 kind 集群的节点名，拓扑早换了 |
| 7 | 同一件事四处文档四个说法 | 状态标记必须带日期 + 证据位置，否则必然互相矛盾 |
| 8 | 把 `minMember=1` 说成「整组 8 张必须同时落地」 | gang 规模读 `PodGroup.spec.minMember`，不是 `replicas` |
| 9 | 把 `PodsReadyTimeout` 写成「被队列抢占」 | `Evicted=True` 不等于被抢占，要认 `preempt` / `reclamation` 语义 |
| 10 | 队列显示 24、KPI 显示 16 | 两个口径：Kueue 准入即记账 vs 已绑定 Pod 实算 |
| 11 | 选了 rdma 却落到 tcp | zoneaware 的 30 分被 
odeorder 的双 0–100 相加压过，权重提到 100 |

---

## 1. 「项目里没有自研调度插件」——错得最离谱的一条

**现象**：讨论「偏好怎么验证」时，我先查了 volcano configmap 和调度器日志，看到 tiers 里有 `zoneaware` 却没去仓库翻代码，直接下了「项目没有自研插件，偏好只存在于 API 字段里」的结论。用户当场指出「代码里不是有一个自定义的打分钩子么」。

**事实**：
- `scheduler-plugin/zoneaware/zoneaware.go`：`ssn.AddNodeOrderFn(PluginName, ...)`，纯打分钩子；
- 线上镜像 `172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware2`（不是官方镜像）；
- configmap `zoneaware.zoneWeight=100 / networkWeight=100`，日志每轮 `zoneaware: session open, zoneWeight=100.0 networkWeight=100.0`；
- 还有 `build.sh` / `rebuild-and-switch.sh` / `test-h.sh` 一整套构建与验证脚本。

**根因**：判断「有没有某个能力」时只看运行时配置（configmap / 日志 / 镜像 tag 的一行），没看代码仓库。「配置里出现某个插件名」和「这个插件是本仓库自研的」是两件事。

**处理**：以仓库为准复核，把 `docs/01`、`docs/03`、`docs/06`、`README`、`docs/09 §7` 五处口径统一为「✅ 真集群已验证」。

**教训**：结论涉及「有没有实现」时，先 `Grep` 仓库目录，再看运行时；两者都看过才开口。

---

## 2. 页面找不到「偏好设置」，以及它背后的真因

**现象**：用户在页面上找不到任何可用区/网络偏好的入口。查下来 `index.html` 里「偏好」只出现在两条示例文案中，提交表单（`live.js` 的 `formModal`）只有 name / queue / gpuPerPod / replicas / minAvailable / duration。

**更重要的真因**：后端 `POST /api/jobs` 有 `zone` 字段，但它同时干了两件事：

```go
podAnn["scheduler.zoneaware.volcano.sh/preferred-zone"] = body.Zone  // 软，给插件打分
nodeSelector = map[string]interface{}{"topology.zone": body.Zone}    // 硬过滤，先于打分
```

`nodeSelector` 是 kubelet 级硬约束，候选在打分之前就被砍成一个可用区，70 分权重没有任何第二个候选可比 —— **插件被调用也等于空转**。

**实测证据**（2026-12-16）：

| 探针 | 注解 | 落点 | 说明 |
|---|---|---|---|
| 偏好 az2 | ✓ | `gpu-node-03`（az2）| 命中 |
| 偏好 `az9`（不存在的区）| ✓ | `gpu-node-02`（az1）| **照样调度成功** → 插件只打分不过滤 |
| 无偏好 | – | `gpu-node-01` | 中性分 50，交给默认 nodeorder |

**处理**（提交 `2593544`）：`POST /api/jobs` 拆成三个字段 —— `zonePreference` / `networkPreference`（软，只写注解）、`zoneHard`（硬，写 `nodeSelector`），老字段 `zone` 兼容为硬约束；两者指向不同区时告警并丢弃软偏好；表单加三个下拉（选项从真实节点推导），并把一直没暴露的 `preferred-network` 补上。`index.html` 未改，全部走 `live.js` 的 `formModal`。

> **后续已回滚（2026-12-16，现状以此为准）**：用户随后三次收窄需求——"新建任务卡片只需要网络偏好即可（我们是做演示）"
> → "不需要硬约束" → "去掉这个硬约束勾选"。落地结果是：`zoneHard` 字段与 `nodeSelector` 写入**全部删除**
> （提交 `8eb16fc`），`POST /api/jobs` 只收 `zone` / `zonePreference` / `networkPreference` 三个兼容字段，
> 表单只剩**一个网络偏好下拉**。本节记录的是当时的诊断与首版修法，不代表当前接口形状。
>
> **再回补（2026-12-16 晚）：只回补"区域硬亲和"，形态换了**。用户要演示亲和性，要求表单里加回硬约束。
> 这次不再用 `nodeSelector`，而是 `requiredDuringSchedulingIgnoredDuringExecution` 的
> `nodeAffinity`（`topology.zone In [值]`）：语义同样是"不满足就不调度"，但对象类型不同——
> 页面和事件能引到「亲和性不满足」，而 `nodeSelector` 会和其它 `matchLabels` 混在一起说不清。
> 另外 `zoneHard` 的取值必须落在**真实存在且 Ready 的节点**所属可用区上，否则提交即 400（列出可选可区），
> 不留死作业。软偏好 `networkPreference` 保持原样：一软一硬，两个下拉，演示时正好对照。

**教训**：一个字段同时表达「偏好」和「约束」时，弱的那层永远不起作用。调度类参数要么软要么硬，必须显式区分。

---

## 3. 探针一提交就 Pending：自己把探针做坏了

**现象**：按控制台的形状写探针（PodGroup 带 `minResources` 含 `nvidia.com/gpu`），16 张空闲卡、1 卡作业，永远 Pending，PodGroup 事件只有 `queue resource quota insufficient`。

**根因**：见第 4 条。控制台写的 `minResources` 会触发 Volcano 的额度判断，探针照抄后就复现了这个坑，而不是复现「打分」。

**处理**：验证打分用的探针必须写成 **PodGroup（`minMember: 1`，不写 `minResources`）+ Pod（注解声明偏好）**，这样 Volcano 的 `JobEnqueueable` 里 `MinResources == nil` 分支直接 `Permit`，绕过额度判断。

**教训**：验证某个机制时，探针要尽量只保留被测的那个变量；照抄生产对象的完整形状，很可能把别处的 bug 一起带进来。

---

## 4. `PodGroup.minResources` 里带 GPU ⇒ 永远「队列额度不足」

**现象**：Kueue 已准入、Pod 已创建，就是不落地；调度器日志里连 `Try to allocate resource to N tasks of Job` 都没有 —— 它根本没进 allocate 阶段。

**二分定位**（同一批探针，只有 PodGroup 不同）：

| 探针 | `minResources` | 结果 |
|---|---|---|
| `iso-a` | 不写 | Running |
| `iso-d` | 只有 `cpu / memory` | Running |
| `iso-c` | 只有 `nvidia.com/gpu: "1"` | Pending |
| `iso-b` | cpu + memory + gpu | Pending |
| `iso-e` | `nvidia.com/gpu: "1000m"` | Pending（与写法无关）|

**根因**：`pkg/scheduler/plugins/proportion/proportion.go` 的 `JobEnqueueable`：

```go
if job.PodGroup.Spec.MinResources == nil { return util.Permit }   // 没写就放行
minReq := job.GetMinResources()
r := minReq.Clone().Add(attr.allocated).Add(attr.inqueue).Sub(attr.elastic)
if r.LessEqualWithDimension(attr.realCapability, minReq) { ... } else {
    ssn.RecordPodGroupEvent(..., "queue resource quota insufficient")   // 就是这条
    return util.Reject
}
```

`attr.realCapability` 是队列按 `weight` 从集群分到的份额。四个部门队列 `weight` 都是 1，24 卡 ÷ 4 ≈ 6 卡/队列；`dept-a` 已分配 8 卡 —— 超过自己的份额，于是任何带 GPU 的 `minResources` 新作业都被 `8 + 1 > 6` 拒掉。CPU 那一维份额够大（32 核 ÷ 4 = 8 核），所以只写 cpu/memory 的探针不受影响。

**这是「Volcano 报 overused 但集群明明有空卡」的同源问题**：Kueue 管配额之后，Volcano 侧还留着 overcommit / proportion 两层额度判断，两者会打架。

**待定解法**（需要决策）：控制台不再往 `minResources` 写 GPU 项（gang 交给 `minMember`，节点级 GPU 交给 task requests，配额只由 Kueue 裁决）。另外两条（调大 weight、摘掉 proportion 插件）都是治标或副作用更大。

**教训**：`minResources` 在 Volcano 里不只是「gang 最小资源」，同时是 overcommit / proportion 的**入队额度凭证**。在已有外部配额系统时，它等于给配额加了第二个判官。

---

## 5. 「钩子没生效」其实是日志被冲掉了

**现象**：`kubectl -n volcano-system logs deploy/volcano-scheduler --tail=2000 | grep "zoneaware: task"` 返回 0 条，很容易下结论「插件没被调用」。

**根因**：调度器每秒一轮 session，`Try to allocate ...` / `overused, ignore it` 刷得极快，`--tail=6000` 只覆盖两三分钟。3 小时前那次放置早被冲掉。

**处理**：判断「钩子是否被调用」不能事后回溯，必须**当场触发一次分配**（起 1 卡探针），同一秒就能看到 `zoneaware.go:109] zoneaware: task ... placed on node ...`。

**教训**：可观测性分两层 —— 「配置生效」看 `session open` 那行；「真的被调用」必须有一次真实放置。两者不能互相代替。

---

## 6. `test-h.sh` 跑出来全是错的：拓扑早换了

**现象**：脚本头注释写着 `k3s-server=az1/rdma`、`work01=az1/tcp`、`work02=az2/rdma`，而当前集群是 `gpu-node-01/02 = az1·rdma`、`gpu-node-03 = az2·tcp`，三台机器上根本没有 `k3s-server`。

**处理**：重写脚本 —— 按当前拓扑生成四用例（软偏好 az2 / 偏好不存在的 az9 / 偏好 rdma / `nodeSelector` 硬约束 az2），判据写成显式断言（`chk <pod> <期望节点>`），日志 grep 只认 `zoneaware: task`，跑完自动删 Pod + PodGroup（`KEEP=1` 可保留）。

**实测**：四用例全过，日志四行打点齐全。

**教训**：写死的节点名/可用区名是脚本腐化的头号原因。验证脚本最好从 `kubectl get nodes` 现读标签，或者至少在头部注明「拓扑变更后必须同步这里」。

---

## 7. 同一件事在四处文档里有四个说法

**现象**：模块 H 同时存在 —— `README` 标「打分钩子生效」、`docs/01` 标「⚪ 仅设计」、`docs/03` 标题写「⚪ 仅设计」并附「照下面敲会得到 plugin not found」、`docs/06` 标「未实机验证」、`docs/09 §153` 写「已落 `k3s-server`/`work02`（旧集群节点名）」。读者无法判断哪个是真的。

**处理**：统一为「✅ 真集群已验证 · 2026-12-16」，并写明验证脚本、四用例结果、日志判据；旧 kind 集群那次记录保留在 `docs/09 §7` 并标注「旧集群」。

**教训**：状态标记必须自带 **日期 + 证据位置 + 环境**。只写「已验证/未验证」，换一次集群就会变成互相矛盾的断言。

---

## 8. 把 `minMember=1` 说成「整组 8 张必须同时落地」

**现象**：作业 `trrain-test-c` 排队时，我给出的解释是「gang 需要 8 张卡同时落地」，用户反问「minMember 明明才 1」。

**根因**：把 `replicas`（8 个 Pod）当成 gang 规模。gang 的规模是 `PodGroup.spec.minMember`，`replicas` 只决定总 Pod 数；`minMember=1` 时任何一个 Pod 落地就能跑。

**处理**：原因文案改为「那一刻调度器视角没有可落地的卡」，并修掉三处同源缺陷：事件里拿 `minMember` 当整组规模、`free ≥ need` 时无证据断言「落不到节点/可用区」、页面「空闲卡」口径与 Volcano 可分配口径不一致。

**教训**：调度类结论必须落到 CRD 的具体字段上（`minMember` / `minResources` / `nodeSelector`），不能拿「Pod 数」代替。

---

## 9. `Evicted=True` 被当成「被抢占」

**现象**：页面把 `trrain-test-2` 写成「被队列 其他队列 抢占（PodsReadyTimeout）」。

**根因**：`PodsReadyTimeout` 同样会写 `Evicted=True`，只看这个条件分不清「抢占/回收」和「Pod 启动超时」。

**处理**：只认 `preempt` / `reclamation` 语义（含 `InCohortReclamation`）；cohort 回收时两条条件时间戳相同，取更具体的那条；preemptor 从 condition message 的 `/gpu-cohort/cq-dept-b` 抠成 `dept-b`；k8s 那条英文 `Stopped…Preempted to accommodate…` 显式跳过，改由 `kueue-condition` 来源按真实时刻写一条 err 级任务事件，同一次抢占不重复刷。

**教训**：Kubernetes 的「条件为真」往往有多种原因，归因要读 `reason` / `message`，不能只看 `type + status`。

---

## 10. 队列 24、KPI 16：两个口径，不是 bug

**现象**：队列页 `dept-a` 显示已用 24（借用 16），顶部 KPI 只显示 16。

**根因**：队列页数字来自 Kueue `flavorsUsage` —— **准入即记账**（4 个 Workload 共 24 卡）；KPI 来自已绑定 Pod 实算（16 卡）。差额 8 卡 = 一个已准入但 8 个 Pod 全 Pending 的作业。

**处理**：暂未改页面，口径差异已记录；要改的话建议标注为「配额占用 / 物理占用」两栏。

**教训**：同一屏上的两个数字如果不是同一个来源，要么对齐来源，要么在 UI 上区分名字 —— 否则永远像 bug。

---

## 11. 「超过队列 nominal」不等于「会排队」

**现象**：`dept-a` 显示已准入 8/8 张时，从控制台提交 1 卡作业，接口返回一句「超出部分会停在
WaitingForQuota 排队（Pod 不创建）」——但十几秒后 Pod 就在 `gpu-node-01` Running 了。

**根因**：这句预警是按「`quotaReserved + need > capability`」算的，而配额语义已经从
`Any + borrowingLimit` 改成「以集群上限为准」（四个 CQ 都删了 `borrowingLimit`）。超出 nominal 的部分
Kueue 会直接从 cohort / 集群空闲卡借，属于正常路径，不是异常。预警逻辑停留在旧语义上。

**处理**：预警条件补上「集群空闲卡也不够这次最小可运行集」这一条——只有凑不出才提示，否则静默通过。
实测 `dept-a` 8/8 时再交 1 卡作业，接口返回 `{"ok":true}` 无 warning，Pod 落 `gpu-node-01` Running；
`regression_test.go` 里那条断言也跟着改成「需要 40 张 > 集群 24 张才预警」。

**教训**：改配额语义时，所有依赖旧语义的**提示文案和测试断言**都得跟着改。它们不会编译失败，
却会持续给用户错误预期——这类"只剩文案是错的"的地方最容易被漏掉。

---

## 12. 「代码改了、页面没变」：已加载的 live.js 不会自己更新

**现象**：表单字段删到只剩网络偏好、服务重启完成、`curl /live.js` 也确认是新内容，但点开「提交任务」
卡片，还是三个偏好项——看起来像根本没改。

**根因**：`Cache-Control: no-store` 只约束「下一次请求」。用户页面早在改动前就加载完了，点按钮执行的是
内存里那份旧 `live.js`。刷新才会重新拉，而演示时没人会去刷新。

**处理**：后端在返回 `index.html` 时，把脚本引用替换成 `/live.js?v=<进程启动毫秒>`。原型文件一个字不动
（约束仍在），每次重启版本号自动变，页面一打开就是当前脚本。

**教训**：只要「静态脚本 + 单页 + 按钮走 JS」，就一定会遇到这个。no-store 解决的是「刷新后是新的」，
解决不了「用户不刷新」。别在排查业务逻辑上浪费时间，先确认浏览器手里的是哪一版脚本。

---

## 13. Volcano TDM：两个「照文档做会静默失效」的坑

**背景**：验证 TDM 时间窗（`scheduler-plugin/tdm/test-tdm.sh`），四段链路 A→B→C 跑通，但前两次都没按预期走。

**坑一：Pod 侧 `volcano.sh/revocable-zone` 只能写 `"*"`。**
源码 `api.GetPodRevocableZone()` 的分支是「注解存在且值不是 `*` → 返回空串」。所以写
`volcano.sh/revocable-zone: testrz`（看起来最符合直觉的写法）会被判成空 → predicate 报
`not allow to dispatch to revocable node`，任务永远上不了 revocable 节点。正确姿势只有两种：只写
`volcano.sh/preemptable: "true"`（等价于 `*`），或把 revocable-zone 写成 `"*"`。实测日志就是这个现象：
作业带注解却被拒，且没有任何「值非法」的提示。

**坑二：没有 `shuffle` action 就永远不会驱逐。**
TDM 只是在 `VictimTasksFn` 里「报候选」，真正执行删除的是 `shuffle` action（
`actions/shuffle/shuffle.go` 里 `ssn.VictimTasks()` + `ssn.Evict()`）。`preempt` action 只在有
Pending 作业时才跑，不会因为「窗口到点」去驱逐。我们原 actions 是
`enqueue, allocate, backfill, preempt, reclaim`，越窗后 Pod 一直 Running、日志里一条驱逐记录都没有；
补上 `shuffle` 后 30 秒内 Pod 被删、Job 重建、新 Pod Pending。

**坑二续（2026-12-17 的结论：最终不用 `shuffle`）**：把 `shuffle` 加回 actions 后驱逐确实恢复，
但每次 `Evict` 都可能撞 `panic: resource is not sufficient to do operation`（
`Session.Evict → NodeInfo.RemoveTask → Resource.Sub`，cache 已因 Pod 删除事件扣过一次账，
session 再扣一次），三次关闭窗口的试验里崩了两次，调度器 CrashLoop 一轮才自愈。所以现在
actions 里**明确不带 `shuffle`**，越窗驱逐改由控制台 `backend/tidewatch.go` 每 10 秒执行：
窗口外删 revocable 节点上带 `volcano.sh/preemptable: "true"` 的 Pod，实测关窗后 ≤10 秒触发、
调度器 `restartCount` 全程为 0。代价是控制台必须活着——它停了就只剩准入闸门。

**坑三（顺带）**：调度器容器是 UTC（宿主 CST，差 8 小时）。窗口按本地时间写，等于整体错窗。

**实测结论（A→B→C 全绿）**：
- 窗口内：`preemptable` 作业落 `gpu-node-03`（唯一 revocable 节点）
- 越窗：原 Pod 被删，Job 重建的新 Pod `Pending`，事件原文
  `0/3 nodes are unavailable: 1 current time beyond revocable zone testrz:06:00-07:00, 2 node(s) didn't match Pod's node affinity/selector`
- 窗口重开：同一 Pod 自动恢复 `Running`，不需要人工干预

**教训**：这类「能力挂在插件上、执行挂在内置 action 上」的设计，配置只加一半是完全静默的——不报错、
不告警，只是什么都不发生。验证时必须盯「副作用是否真的出现」，而不是「配置是否被接受」。

---

## 14. 容器时区：`date` 对了不等于进程对了

TDM 窗口按调度器进程的 `time.Now()` 判定，而 volcano-scheduler 镜像是 UTC、宿主是 CST，差 8 小时：窗口写 20:00-08:00，实际生效的是 04:00-16:00。

试错顺序（前两步都是假成功）：

| 做法 | `date` 输出 | 进程内 `time.Now()` |
|---|---|---|
| `TZ=Asia/Shanghai` | 仍是 UTC | UTC（镜像里没有 zoneinfo，回退） |
| `TZ=CST-8`（POSIX 偏移） | ✅ 16:47 CST | ❌ 仍是 UTC（klog 时间戳 `I1216 08:47`） |
| `TZ=Asia/Shanghai` + hostPath 挂 `/usr/share/zoneinfo` | ✅ | ✅ `I1216 16:47` |

**关键**：镜像是 distroless 风格，既没有 `/usr/share/zoneinfo` 也没有 `/etc/localtime`，所以只改环境变量永远解析失败。必须把宿主的 zoneinfo 只读挂进来。

**验证要盯两处**，只看 `date` 会被 `CST-8` 骗过：
```
kubectl -n volcano-system exec deploy/volcano-scheduler -- date
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=2   # klog 前缀小时数
```
补丁清单：`deploy/volcano/scheduler-timezone.patch.yaml`（裸 manifest 安装，`helm upgrade` 若存在需重打）。

---

## 15. TDM 驱逐一定消耗 `backoffLimit`，`podFailurePolicy` 救不了

TDM 越窗后 Pod 被删，Job controller 会记一次失败，`backoffLimit: 0` 直接判 `BackoffLimitExceeded`，作业再也不会回来。想用 `podFailurePolicy` 把这次失败豁免掉——**不行**，实测四组：

| 删除方式 | `podFailurePolicy` | 结果（均 `backoffLimit: 0`） |
|---|---|---|
| `kubectl delete pod` | 无 | `failed=1`，`BackoffLimitExceeded` |
| `kubectl delete pod` | `Ignore` + `onPodConditions DisruptionTarget` | 同样 `failed=1` —— 策略未生效 |
| Eviction 子资源 | 无 | `failed=1`，4 秒内判死 |
| Eviction 子资源 | `Ignore` + `onPodConditions DisruptionTarget` | **`failed=0`，12 秒后重建 Pod，Job 存活** |

原因在状态流转：策略只在 Pod 走完 `Failed/Evicted` 时才被评估；`delete` 让对象直接消失，controller 走的是「少了一个 Pod」的记账路径，策略没有出场机会。而 Volcano 走的正是 `delete`：

```go
// pkg/scheduler/cache/cache.go:245
// Evict will send delete pod request to api server
func (de *defaultEvictor) Evict(p *v1.Pod, reason string) error {
	...
	de.kubeclient.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{})
```

`shuffle → ssn.Evict → SchedulerCache.Evict → defaultEvictor.Evict → Pods.Delete`。要让它走 Eviction 子资源得改 Volcano 源码，且每个 Job 还得自带策略，不值。（本项目 2026-12-17 起已不用 `shuffle`，驱逐由控制台 `tidewatch` 直接 `Pods.Delete`，同一个结论：走的是删除、不是 Eviction 子资源。）

**推论**：TDM 场景下「Pod 被驱逐」与「Job 不失败」只能二选一，没有第三条路。

### 本项目的选择：不自动驱逐，跑完为止

不用 `backoffLimit` 换命，而是让 Pod 根本不被选为 victim。`tdm.go:358` 挑 victim 只认一个门槛：

```go
for _, task := range node.Tasks {
	if task.Preemptable {            // 唯一条件
		if task.Status == api.Running { ... }
```

`Preemptable` 来自 `volcano.sh/preemptable` 注解，**无注解时默认 true**。所以给训练作业加 `volcano.sh/preemptable: "false"`：

- 越窗时不会被选中（控制台 `tidewatch` 只挑注解为 `"true"` 的 Pod），Pod 继续跑到自己结束
- 窗口外只是该节点不再接受新 Pod（predicate 仍返回 `current time beyond revocable zone`）
- 不消耗任何重试额度，作业不会因为切窗被判死

副作用要知道：加了 `false` 之后演示里「驱逐 → Pending → 窗口重开自动恢复」那条链**不会出现**，因为根本没人挑它。要复现那条链，得临时把注解设回 `true`（或去掉）。

### 两个值的含义（若要演示驱逐）

| `backoffLimit` | 行为 |
|---|---|
| `0` | 第一次让位就 `BackoffLimitExceeded`，窗口重开也没有 Pod 回来 |
| `6` | 约一周（每天耗 1 次），`test-tdm.sh` 用的就是它 |

代价是它同时放宽了真实故障的重试上限，原因面板会一直显示「排队中」，看起来像调度问题。所以只适合演示，不适合作为生产默认。

---

## 更早的死路（省得再走一遍）

- `PodGroup.spec.priority` 不存在，`Job.spec.template` 不可变，`PriorityClass.value` 不可变；
- Volcano `Queue.capability` 与 Kueue cohort 借用冲突，会挡死已准入作业 —— 本项目不往 Queue 写 `capability`；
- `borrowingLimit` 用整份 `kubectl apply` 会把 `dept-c` 退回旧值，只能逐对象 `patch` / `replace`；
- `borrowingLimit` 不追溯已准入作业；最终选择删掉它，以集群上限为准；
- Volcano 的 `preempt` 在 v1.12 没有优先级门槛，抢占完全靠 Kueue 准入与优先级；
- 事件面板别把节点/ Pod / Job 事件混进来：调度事件只围绕 **PodGroup**（相位变化、gang 结论、被抢占回收），
  操作记录走日志（`/api/audit`）。

---

## 卡位要显示"第几张卡"（2026-12-16）

**目的**：卡位图原来按请求数顺序占位，物理卡号是猜的。改成读 kubelet 的 PodResources 账本。

- 分配事实只在 kubelet 手里：device plugin 的 `Allocate()` **收不到 Pod 身份**，Pod spec 也不可变，
  所以"哪个 Pod 拿了哪几个 deviceID"只能问 kubelet，官方出口是 `/var/lib/kubelet/pod-resources/kubelet.sock`
  的 `List()`（不要解析 `kubelet_internal_checkpoint`，那是内部格式）。
- 做法：`fake-gpu` DaemonSet 里加一个 5s 只读循环 → merge patch 节点注解 `gpu-pool.fake/alloc` →
  控制台按 deviceID 尾号落位，注解缺失就降级顺序填充。

三个当场踩到的坑：

1. **Windows 上 `go build` 出来的文件没有执行位**，`COPY` 进 scratch 镜像后容器报
   `exec: "/fake-gpu": permission denied`。构建前 `chmod +x`（或 Dockerfile 里显式 `--chmod=755`）。
2. **同 tag 覆盖推送 + `imagePullPolicy: IfNotPresent`**：node-01/02 拉到新层，node-03 继续用旧 digest，
   表现为"两个节点正常、一个节点起不来"。本地 registry 场景直接 `Always`，或用不可变 tag。
3. **写节点注解需要权限**：DaemonSet 原来用 default SA，patch nodes 直接 403；补
   `deploy/fake-gpu/rbac.yaml`（nodes 的 get/list/patch）并给 Pod 指定 `serviceAccountName`。
   另外 `NODE_NAME` 必须用 downward API 从 `spec.nodeName` 取——容器 hostname 是 Pod 名，写注解会 404。

还有一个认知点：devicID 不连续是**正常的**，kubelet 给的往往是 05/06 而不是 00/01；别把它当 bug 去"修"。

---

## 调度事件要写清"几张卡"（2026-12-16）

要求：事件正文必须体现这次占了几张卡、回收了几张，不能只写"4 个 Pod 落地"让人自己乘。

改的时候撞出两个真 bug，都值得记：

1. **短作业在时间线上一片空白**。`diff` 只在"看到过上一次相位"时写事件，而 Kueue 准入 + Volcano gang
   常常让 `Inqueue → Running` 在两次快照（2s）之间走完；第一次观测到的就是 `Running`，于是被当成
   "初始状态"静默掉。修法：`App.startedAt` 记进程启动时刻，**首次观测时区分**——创建时间早于启动时刻
   的存量作业跳过（否则重启一次刷一屏旧事件），晚于启动时刻的新作业照常写一条。
2. **两条事件只剩一条**。`Event.ID` 原来用 `UnixNano + Subject`；Windows 上 `time.Now()` 分辨率粗，
   同一轮里连发两条能拿到相同纳秒，ID 撞了就进 `seen` 被丢掉。修法：`eventStore.seq` 自增参与 ID。
   这个坑在 Linux 上几乎不出现，是本地跑测试时暴露的——所以本地 `go test` 别只当形式。

另外提醒：卡数取数走 `jobCards()`（真实 Pod 求和 → `minMember`×单 Pod 卡数），别在文案里直接乘
`MinMember`，排队中的作业 `MinMember` 可能是 0，会写出"需 0 张卡"。

---

## 故障卡标记：做了又删（2026-12-16）

**结论先行**：卡位的 `fault` 态已彻底删除，卡位只剩 `used / free`。原来那套"红一张卡"的做法
（旁路注解 `gpu-pool.fake/unhealthy` + 故障优先于被占 + 顺序填充跳过坏卡）作废，相关代码、测试、
页面图例、部署说明一并移除；集群里残留的注解控制台直接无视。

**为什么删**：这个红格从来没代表过真实状态。假 device plugin 的 `ListAndWatch` 一直报全健康，
kubelet 的 `allocatable` 还是 8，Volcano 照常把 Pod 分到"坏卡"上（`at8-jnbrq` 就落在 `fake-gpu-05`）。
于是页面出现三种自相矛盾的读数：红格上跑着 Pod、"已分配"只数 used 格（6 个 Pod 显示成 5）、
概览 KPI 与格子数差 1。一个不改调度结果、也不反映真实的装饰性标记，只会让评审去追不存在的 bug。

**如果将来真要表达卡级故障**，正确做法是让 device plugin 真报 `Unhealthy`（kubelet 会把该卡从
`allocatable` 摘掉，节点 8→7、卡位图少一格），并让调度侧不往上分 Pod——那时页面上的空缺就是事实，
不需要额外的红色标记。

---

## 驱逐后 8 卡作业被报成「占用 16 张卡」（2026-12-16）

**现象**：回归时对 `at12`（8 Pod × 1 卡）点「驱逐」，事件立刻变成
`at12 绑定至 gpu-node-01、gpu-node-02、gpu-node-03，占用 16 张卡`。

**根因**：驱逐是删 Pod，Job 控制器马上重建同名的一批新 Pod；旧 Pod 在 Terminating 期间
（`deletionTimestamp` 非空但 `status.phase` 还是 `Running`）与新 Pod 同时留在 API 里，
`loadJobs` 用「Pod 请求求和」算卡数，两边都算 → 8 + 8 = 16。

**修法**：加 `kube.go: podAlive`——结束（Succeeded/Failed）和删除中（`deletionTimestamp != nil`）的 Pod
一律不计；节点卡位、未绑定 Pod、Job 聚合三处统一走它。`TestPodAliveSkipsTerminating` 覆盖五种相位。

**残留现象（正常）**：Pod 刚删的一二十秒内，节点注解 `gpu-pool.fake/alloc` 里可能还留着已删 Pod 的
deviceID（fake-gpu 5s 一轮），页面会短暂出现「格子比 used 多一格」，下一轮自愈。

---

## 网络偏好"选了 rdma 却落到 tcp"：权重被 nodeorder 压过（2026-12-16）

**现象**：作业 `at1`／`at2` 都在提交时选了网络偏好 `rdma`，`at2` 的 8 个 Pod 却有 3 个落在 tcp 节点
`gpu-node-03`（01×3 / 02×2 / 03×3）。

**根因不是键名、不是插件没加载、也不是容量不够**：Volcano 汇总节点分是**各插件原始分直接相加、不做归一化**
（`util/scheduler_helper.go` 的 `PrioritizeNodes`：`reduceScore + orderScore + batchScore`），而
`nodeorder` 一个插件内部就把 `leastAllocated(0–100)` 与 `balancedAllocation(0–100)` **相加**返回
（`plugins/nodeorder/nodeorder.go`），分值量级 0–200；`zoneaware` 当时的 `networkWeight=30` 只有一个 30 分的筹码。

按 k8s 原公式用真实容量复算第一颗 Pod（节点 `cpu=2`、`memory≈7.6Gi`、`gpu=8`）：

| 节点 | 网络 | LeastAllocated | BalancedAllocation | nodeorder 小计 | zoneaware | 合计 |
|---|---|---|---|---|---|---|
| gpu-node-01 | rdma | 79.2 | 77.0 | 156.2 | +30 | 186.2 |
| gpu-node-02 | rdma | 69.2 | 78.0 | 147.2 | +30 | 177.2 |
| gpu-node-03 | tcp | 93.3 | 95.9 | 189.2 | 0 | **189.2** |

nodeorder 的 33 分差距把网络偏好的 30 分抵掉还倒亏 3 分。两个放大器：节点只有 **2 核**，一颗 Pod 请求
100m 就占 5%，`leastAllocated` 里 cpu:memory=50:50，空机直接领先 14–24 分；`balancedAllocation` 里
GPU 按 1/8 步进，被占一半的节点再亏 18–19 分。

**处理**：把两个权重都提到 `100`（`zoneaware.zoneWeight=100 / networkWeight=100`），让偏好分和 nodeorder
同量级。演示项目只要求证明插件生效，不做归一化改造。

**验证**（清空作业后连续提交两个对照作业）：

| 作业 | 偏好 | 期望 | 实测落点 |
|---|---|---|---|
| `at4`（dept-a，8×1 卡）| `rdma` | 只落 az1 的 rdma 节点 | 01×4 + 02×4，tcp 节点 0 |
| `at5`（dept-b，4×1 卡）| `tcp` | 只落 tcp 节点 | 03×4 |

日志对照：`zoneaware: session open, zoneWeight=100.0 networkWeight=100.0`，
`Binding Task <gpu-pool/at4-xxx> to node <gpu-node-01>` + `zoneaware: task gpu-pool/at4-xxx placed on node gpu-node-01`。

**教训**：软偏好的权重不是"百分比"，是"跟别的插件比大小"。上游 `nodeorder` 是双 0–100 相加，
任何想生效的偏好分都必须先对齐到这个量级。

## `reclaimWithinCohort: Any` 被控制台自己改回 `LowerPriority`（2026-12-16）

**现象**：`ct1`（dept-c，4 卡）提交后永远 `Suspended` / `Inqueue`，Workload 只有
`QuotaReserved=False reason=WaitingForQuota`；`kubectl get events` 里一条 `Preempted` 都没有。
四个 ClusterQueue 的 YAML 都写着 `reclaimWithinCohort: Any`，`cq-dept-c` 的
`last-applied-configuration` 注解也是 `Any`——看着不该有问题。

**真因**：live 值只有 `cq-dept-c` 是 `LowerPriority`，a/b/d 都是 `Any`。漂移来自
`backend/api.go` 的 `ensureClusterQueue`：队列已存在时用 merge patch 把 `spec.preemption`
**整块覆盖**，而覆盖进去的 `reclaimWithinCohort` 是代码里写死的 `LowerPriority`，跟
`deploy/kueue/10-resource-flavor-and-cq.yaml` 和 docs 的口径不一致。dept-c 曾被控制台改过配额
（队列 C 6 → 8），走了这条 patch，策略就被静默降级了。

叠加第二层：集群里所有演示作业 `priority=0`（Job 不带 `priorityClassName`），`LowerPriority`
只能抢严格更低的优先级 → 平级一个都抢不动 → 回收永远不成立。`last-applied` 注解停留在旧值，
所以光看注解会被骗。

**处理**：把这段抽成 `clusterQueuePreemption()`，`reclaimWithinCohort` 改回 `Any`，建队列与改配额
共用同一份取值；`regression_test.go` 的 `TestQueueWritesReclaimAny` 断言改配额、建队列两条路径
写出去的都是 `Any`；集群侧对 `cq-dept-c` 打一次 merge patch 修正现状。

**验证**（真集群，2026-12-16 21:58）：patch 完成后数秒内 Kueue 把借用方 `bt1`（dept-b，8 卡）
整组驱逐，`ct1` 随即 `QuotaReserved / Admitted` 并落到 `gpu-node-03`，事件链完整：

```
bt1 的 PodGroup 被队列 dept-c 抢占（cohort 内回收）：回收 8 张卡，PodGroup 回到 Inqueue
ct1 绑定至 gpu-node-03，占用 4 张卡
ct1 卡位落定：gpu-node-03 卡位 #1、#3-#4、#7，占用 4 张卡
```

随后用控制台 `POST /api/queues/dept-c/capability` 改一次配额，`spec.preemption` 仍为 `Any`。

**教训**：配额只有一处（nominalQuota），但 `preemption` 这类"顺带写入"的字段同样会被改配额的
patch 覆盖。凡是 patch 里带上的字段，都必须与清单、文档同源，否则一次改配额就能把策略改掉，
而页面上完全看不出来。

## 控制台改配额会把 `spec.preemption` 一起重写

`ensureClusterQueue` 在"已存在"分支用 merge patch 覆盖 `resourceGroups / cohortName / preemption`
三块。前三者是改配额的意图，`preemption` 只是顺带 —— 但它是调度语义的一部分，写错等于关掉回收。
因此：改完配额要顺手核对一次

```bash
kubectl get clusterqueue cq-<queue> -o jsonpath='{.spec.preemption.reclaimWithinCohort}'
```

期望 `Any`。四个部门 CQ 现在**一律**进 `gpu-cohort` 并写 `Any`（不再看 Volcano 的
`Queue.spec.reclaimable`，见下一节）。


## 「回收 4 张卡却只显示 2 个卡位」：卡数取错分母

现象：作业 `minMember=1`、4 个 Pod，az1 当时只剩 2 张空闲，Pod 分批落地（2 → 4）。
时间线里先写「占用 4 张卡」，结束时写「回收 4 张卡（原占 2 个卡位）」——卡数和卡位对不上。

三层原因：

1. 「N 张卡」取的是 `jobCards()`（作业**所有** Pod 的 requests 之和，含还没落地的 Pending Pod）；
2. `jobSlotText` 的 `exact` 只校验「已绑定的 Pod 都被 `gpu-pool.fake/alloc` 覆盖」，
   不校验作业声明要跑几个 Pod，只落 2 个时也被当成了真值；
3. 卡位文案缓存在 `eventStore`，只在相位变化时写一次，后面 2 个 Pod 落地不再刷新，
   结束时用的是半份缓存。

修法：

- `jobSlotText` 的分母改成 `max(活着的 Pod 数, TargetPods)`（batch Job 的 parallelism/completions），
  全部落地才算 `exact`；短作业的 Pod 陆续退出时不会因为「只剩 2 个」而误判落齐。
- 分批落地阶段照样写卡位，但只写 **kubelet 已认账的格号**（`jobSlotTextConfirmed`，不做顺序兜底），
  文案是「已落地 3 张 / 共需 5 张，已确认卡位 gpu-node-01 卡位 #1、#3、#8」；
  新增格号时补一条「整组仍在落地」的进度事件，否则时间线上看不到到底占了哪几格。
- 结束时的回收卡数与卡位同源：优先用「卡位落定」缓存（`slotTextCards` 反算格数），
  没有就退到「已确认卡位」，再没有才用运行期记录的最大落地量（只增不减）。
- 前端 `minMember` 默认跟随「Pod 数量」（`formModal` 新增 `followKey` 字段联动），
  默认 1 会让 gang 形同虚设、Pod 分批落地。

验证（真集群 et5：5 Pod / minMember=1 / 硬 az1 / az1 只剩 4 张空闲）：

```
et5 绑定至 gpu-node-01，已落地 3 张 / 共需 5 张，已确认卡位 gpu-node-01 卡位 #1、#3、#8
et5 整组仍在落地：已落地 4 张 / 共需 5 张，已确认卡位 gpu-node-01 卡位 #1、#3、#8、gpu-node-02 卡位 #8
```

单测：`TestSlotWaitsAllPodsThenRecyclesFullSet`、`TestSlotExactUsesDeclaredPodCount`、
`TestCompletedWithConfirmedSlots`、`TestCompletedWithoutFullSlotsUsesLanded`、`TestSlotTextCards`。

## at12 为什么 Failed：Volcano 跨队列 reclaim 把 gang 作业拆了

现象：`at12`（dept-a，`completions=8 parallelism=8`，`minMember=8`，`backoffLimit: 0`）跑着跑着整组 Failed，
而 Kueue 侧没报任何配额问题。

真因不在 Kueue，在**落地层**：`ct2`（dept-c）进缓存时，dept-c 名义配额 8、实际只用 4，
Kueue 直接准入；但物理 24 张已被 at12(8)+bt1(8)+ct1(4)+dt1(4) 占满，三节点都
`Insufficient nvidia.com/gpu`。Volcano 的 reclaim 插件看到别的队列「超额」，就按 Pod 抢：

```
Try to reclaim Task gpu-pool/at12-69jlf for Tasks gpu-pool/ct2-b4wrl
Evicting pod at12-69jlf, because of reclaim
```

gang 是**全有或全无**：拿走 1 个 Pod，`minMember=8` 立刻不成立，剩余 7 个也退出；
`backoffLimit: 0` 让 Job 一次触顶直接 `BackoffLimitExceeded → Failed`（同一轮 `bt1` 也被抢死）。

为什么它敢抢：四个 Volcano Queue 的 `spec.capability` 全空（这是刻意的，见 `deploy/queues.yaml`），
调度器算出 `deserved ... nvidia.com/gpu 8000`，认为「别的队列多占了」；加上全员 `priority=0`、
无 `guarantee`，挑谁全看遍历顺序。根子是 `ΣnominalQuota=28 > 物理 24`，超额部分本该只排队。

**处置（方案 2，已落地）**：关掉 Volcano 的跨队列 reclaim，跨队列回收只交给 Kueue
（`reclaimWithinCohort: Any`，以整组 Workload 为单位驱逐，不会拆 gang）。

```bash
kubectl patch queue dept-a --type=merge -p '{"spec":{"reclaimable":false}}'   # b/c/d 同
```

配套三个改动：

1. `deploy/queues.yaml` 四队列改 `reclaimable: false`，并在文件头写清两套同名概念的边界；
2. `handleQueueCreate` 写 Volcano Queue 时**固定** `reclaimable: false`（不再跟随请求参数）；
3. `ensureClusterQueue` 去掉 `reclaimable` 入参：Kueue 的 cohort 归属与 Volcano 的抢占开关彻底解耦。
   之前两者共用一个参数，控制台改一次配额就把 `cq-dept-b` 从 cohort 里踢出去
   （`reclaimWithinCohort` 变成 `Never`，借不到也收不回），这是同一个 bug 的另一半。

**验证**（真集群）：裸 Pod `probe-reclaim`（6 卡、无节点放得下、`queue-name: dept-b`）保持
`Pending <none>`；`at15/ct1/dt2` 全部原样 Running；调度器日志 90 秒内无 `Try to reclaim` / `Evicting`。
改配额后复核：四 CQ 的 `reclaimWithinCohort` 均为 `Any`，`cq-dept-b` 配额回到 4。

**教训**：Kueue 管准入、Volcano 管落地，两层**不能都做回收**。准入层的回收知道 gang 边界，
落地层的 reclaim 只认 Pod —— 同一个集群里同时开两条回收路径，迟早拆掉一个整组作业。

## 按钮「点了没反应」：从占位文案里正则抠名字，吞进了 `')`

现象：任务队列页的「驱逐」按钮点了完全没动静——不弹确认、不发请求、也不报错。

链路（`web/live.js` 的 `bindPlaceholders()`，它把原型里 `alert('原型示意：…')` 的占位按钮接到真接口）：

```js
} else if (/驱逐\s+(\S+)/.test(code)) {        // code = "alert('原型示意：驱逐 ct5')"
  var jn2 = code.match(/驱逐\s+(\S+)/)[1];     // → "ct5')"   \S+ 把结尾的 ' ) 一起吞了
```

于是 `evict('ct5')')` → `findJob()` 查不到 → `if (!j) return;` **静默返回**。
两个小毛病叠成了「无声失败」：名字脏 + 早退不吭声。后端确实收到过脏请求
（`POST /api/jobs/gpu-pool/ct5%27)/evict → 404 {"error":"job gpu-pool/ct5') not found"}`）。

修法（不再解析文案）：

- 新增 `rowName(el)`：从按钮所在行取第一列 `td.name` 作为对象名，`改配额 / 冻结 / 置顶 / 驱逐` 统一用它；
- 分支判断改成 `code.indexOf('的配额' / '冻结队列' / '的优先级' / '驱逐')`，只做分类，不再从文案里抽名字；
- `evict / bump / editQuota / toggleQueue` 取不到对象时改为 `fail('找不到 …，列表可能刚刷新')`，不再静默 return。

验证：线上 `/live.js` 已无 `驱逐\s+` 旧正则（`grep -c` = 0）；五个 Running 作业的「驱逐」按钮
所在行首列分别是 `ct5 / bt3 / at15 / dt2 / ct1`，取到的是干净名字；
`POST /api/jobs/gpu-pool/ui-evict-probe/evict` 在无运行 Pod 时返回结构化错误
`{"ok":false,"error":"…没有可驱逐对象"}`，前端会把它弹出来而不是沉默。

**教训**：写操作按钮的对象名必须来自 DOM 结构（行首主键列），不要从展示文案里正则抠；
`if (!x) return` 在交互路径上等于「假装成功」，一律换成显式报错。

## 「驱逐完立刻又占回去」：suspend 不等于退出调度

现象：在任务队列里点「驱逐」，4 张卡是立刻还回去了，但下一个快照周期（5 秒内）同样的 4 个卡位又被同一个作业占上——
演示时看起来像按钮没生效。

根因在 Kueue 的语义上，`handleEvict` 原来只做两件事：`spec.suspend=true` + 删 Pod。

- `suspend=true` 只是「先别生成 Pod」，Kueue 仍会给 Workload 打
  `Evicted=True / Preempted=True / **Requeued=True**`，把它重新放回待准入列表；
- 配额一空出来，准入器立刻再准入一次（它认的是 Workload，不认 Job 的 suspend 字段），Pod 就重建了。

现场三连（当时三个被驱逐作业）：

```
job-bt4-48157  QuotaReserved=False Admitted=False             ← 在排队
job-ct4-06ba0  Evicted=True Preempted=True Requeued=True      ← 已被重新放回准入队列
job-dt3-4a0ee  Evicted=True Preempted=True Requeued=True
```

修法（「手动驱逐 = 退出调度」）：在 `suspend=true` 之后、删 Pod 之前，把该作业的 Workload 打成
`spec.active=false`（CRD 里 `v1beta2` 已 GA，无需 featureGate；语义是「永不准入，并驱逐在跑的」）。
恢复走新增的 `POST /api/jobs/{ns}/{name}/resume`：先 `active=true` 再 `suspend=false`，作业回到准入队列尾部。

- 后端：`kube.go` 的 `jobInfo.Paused = Suspended && !workload.Active`；`api.go` 的 `jobViews` 把 `Paused` 显示成
  **已驱逐**（盖住 Pending/Preempted），`handleEvict` 返回 `pausedWorkloads`，新增 `handleResume`（无 Workload 时 409）；
- 前端：`live.js` 给「已驱逐」行重建动作列（任务详情 / **恢复**），驱逐确认文案改成三条（卡立即归还 / 停用不再自动准入 / 恢复后回队列尾部）；
- 测试：`TestPausedJobShowsEvictedState`（Paused → 已驱逐；仅 suspend → Pending）。

真集群验证（拿 `ct5` 做，之后已恢复满负荷 24/24）：

```
驱逐前  suspend=false ready=4  active=true   pods=4  dept-c used=8
驱逐    {"deleted":4,"ok":true,"pausedWorkloads":1}
15s 后  suspend=true  ready=0  active=false  Evicted=True/Deactivated
        dept-c used 8→4（ct5 让出的 4 张卡被 dept-d 借走，属正常借用）
40s 后  pods=0                  ← 关键：没有被重新准入
恢复    {"ok":true,"resumedWorkloads":1} → suspend=false active=true → 重新准入、4 个 Pod 起来
```

**教训**：Kueue 里「Job 被挂起」和「Workload 退出调度」是两件事，前者会被 `Requeued` 自动撤销。
凡是要「人明确按下才算退出」的操作，必须落到 `Workload.spec.active`，并且同时提供一个显式的恢复入口——
只做 suspend 的半套实现，会在下一轮准入里被默默回滚，现象就是「点了驱逐没用」。

## 准入成功却永远起不来：`waitForPodsReady` 才是回收手段（2026-12-17）

现象：`dt1`（2 Pod × 2 卡、`minMember=2`）状态一路是「准入通过、配额已预留」，但 Pod 全 Pending。
集群 20 卡在跑、空闲 4 张却碎成 node-01 1 / node-02 2 / node-03 1，整组要「两个节点各 2 卡」，
**碎片永远凑不出来**。Kueue 侧却是 `QuotaReserved=True / Admitted=True / PodsReady=False`——
配额被一个永远跑不起来的作业空占，后面的作业排队等它。

**这类占用不是泄漏，Kueue 也不会自己超时**（默认没有 pods-ready 超时）。打开 `waitForPodsReady` 后才变成
「准入后 N 分钟没就绪 → 撤销准入、退回配额、Job 重新 suspend 排队」。

v1beta2 的正确写法（`kueue-system/kueue-manager-config` → key `controller_manager_config.yaml`）：

```yaml
waitForPodsReady:
  timeout: 3m                 # 必填，Go duration
  blockAdmission: false       # 超时后不回退到「准入前先等 Pod 就绪」的阻塞模式
  recoveryTimeout: 0s
  requeuingStrategy:
    timestamp: Eviction
    backoffBaseSeconds: 10
    backoffMaxSeconds: 120
```

**坑**：v1beta2 **没有 `enable` 字段**。按旧版本文档写 `waitForPodsReady.enable: true`，控制器直接
`CrashLoopBackOff`，日志是 `strict decoding error: unknown field "waitForPodsReady.enable"`。
这一段出现即启用，去掉 `enable` 就正常。改完记得重启 `deploy/kueue-controller-manager`。

真机验证（dt1，timeout=3m）：

```
t+0     QuotaReserved=True Admitted=True  pods=2(Pending) suspend=false dept-d used=8
t+3m    Evicted=True/PodsReadyTimeout  Admitted=False/NoReservation  suspend=true  pods=0
        dept-d used 8→0；dt2/dt3 随即拿到 4 张卡跑起来
```

**页面上的口径**：这条被驱逐的原因不能说成「等配额」——配额给过又被退回，处置方向相反。
新增 `ReasonReadyTimeout`（标签「准入超时退回」），判定条件是
`Workload Evicted=True && reason=PodsReadyTimeout`，并与 `LastPreemptAt` 比新旧：谁更晚谁说话。
同时 `Evicted=True` 的通用「被抢占」分支不再吞掉它，否则页面会报成「被 dept-d 抢占」。

**残留问题**：这条路只是「及时止损」，不解决碎片。`dt1` 会在退避后重新准入、再等 3 分钟、再被退回，循环往复；
真正的解要么提交前做形状预检（量节点侧整组可放），要么调度侧做 bin-pack 减少碎片。

## 调度事件「被抢 2 秒后又报 gang 不满足」：判定不许有两份（2026-12-17）

现象（dt2）：

```
10:08:18  err   dt2 的 PodGroup 被队列 dept-a 抢占（被更高优先级的作业抢占）：回收 2 张卡
10:08:20  warn  dt2 gang 无法满足：最少需 2 张卡，集群空闲 2 张（全局够，但落不到允许的节点上）
```

两条相隔 2 秒，前者才是真相（`kubectl get job dt2`：`suspend: True`、`ready: 0`、pods=0）。
后者的证据是 PodGroup 上 `2/2 tasks ... 2 Releasing` —— 抢占时 Pod 还没删完，Volcano 顺手写的一条短句。

三处原因叠在一起：

1. **闸门看错了信号**：原来的判定是 `Phase 非终态 && Running == 0`。被抢的那一瞬间 `Running` 归零，
   于是「上一轮落地失败」的旧条件被当成了现状；
2. **时间戳是 `time.Now()`**：旧条件被盖上「刚刚」的时间，在时间线上排到了抢占事件**之后**；
3. **同一件事两个来源**：`volcano-condition`（PodGroup 条件）与 `ingestKubeEvents`（PodGroup 原生 Event）
   各写一条，两条互相印证了一个错的说法。

根因是**判定有两份**：任务行的原因走 `reason.go` 的 `explain()`（早已能正确区分「被抢占 / 待准入 /
准入超时退回」），调度事件却自己又判一遍，两边必然分叉。

修法（方案 A）：事件不再自己判，直接采信 `reason.go`。

- 新增 `reasonsOf(s)` 作为「作业为什么没跑起来」的唯一入口，`refresh`、`diff`、`ingestKubeEvents` 共用；
- gang 事件只在作业**此刻真的在落地**时才成立：新增 `notLanding(j, r)` —— 真实 Job 只要
  `suspend=true`（Kueue 还押着、Pod 不存在）或结论是 `preempted / ready-timeout / frozen` 就一律不报 gang；
  孤儿 PodGroup、VolcanoJob 不受这条限制（它们没有 Kueue 准入这一层，PodGroup 条件就是唯一事实）；
- 事件时间改用条件的 `lastTransitionTime`，历史条件不会冒充当下；
- 原生 `Unschedulable` 事件：`staleGangEvent` 判为上一轮遗留的**直接不入时间线**（不是加前缀、也不是降级显示）。
  理由是用户看的是「现在为什么没跑起来」，抢占 / 退回各有专门事件在讲，再挂一条「gang 没凑齐」
  只会让人以为多了一个新故障。留痕交给 `kubectl get events`，控制器只负责讲现状。

验收：`dt2` 时间线上只剩「被抢占」一条，遗留条目彻底不再出现；`TestGangEventOnlyWhileLanding` 同时断言
「被抢的作业不报 gang」和「真在落地的作业必须照旧报 gang」，`TestStaleGangEventFiltering` 顾住
「孤儿 PodGroup 的条件不能被一起过滤掉」——只挡误报，不连带把真故障也过滤了。
