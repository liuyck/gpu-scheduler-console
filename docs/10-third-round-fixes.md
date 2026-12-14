# 第三轮测试缺陷处理记录（D1 ~ D14）

- 输入：`算力池调度控制台-测试用例记录（真实任务）.md`（TC-01 ~ TC-20）
- 代码基线：`e4ff238` 之后的本地改动；本轮修复提交见文末
- 验证环境：`180.184.175.138:6443`（k3s v1.37.3，3 节点 / 24 张假卡），Volcano v1.12.0，Kueue v0.21.1
- 原则：**先定性，再改代码**。测试报告给的现象一律先复现，区分「真 bug」「口径错」「用例本身不可能通过」三类，避免把正确行为改坏。

## 一、结论总览

| 缺陷 | 定性 | 处理 |
|---|---|---|
| D1 capability 不是硬上限，超配作业仍 Running | 现象真实，但**测试的期望写错了**：Volcano 的 `capability` 在 proportion 里不构成准入拦截，“硬上限”是原型界面自己写的错话 | 三处同时纠正：原因文案（不再断言会拦、不再断言 `used>capability` 不可能）、新建队列弹窗说明、提交口新增额度前置校验（409） |
| D2 置顶不触发抢占 | **用例本身不可能通过**：`tc-gang-8` 在 `dept-e`（cap=8、alloc=0），集群只剩 5 张卡，整组要 8 张；置顶只改排队顺序与抢占资格，没有任何动作能凭空变出 3 张卡 | 不伪造“已抢占”。置顶接口返回 `diagnosis`（缺口 / 同队列可抢占 / 跨队列可回收），前端 toast 直接回显 |
| D3 回收/抢占打散 gang 且不收敛 | 现象存在，属 **Volcano 自身行为**（preempt 逐 Pod 驱逐、不以 PodGroup 为单位），控制台无法在服务端修 | 不在 UI 层掩盖；原因是 `tc-fill-a` 等测试作业的 gang 需求高于回收后可用的碎片，已在事件文案里给出「已运行 / 待放置」实证 |
| D4 Failed 作业仍显示“资源等待” | 真 bug（原因判定缺终态分支） | `reason.go` 新增 `failed`/`succeeded` 两个终态分支，先于队列/亲和/gang 判定；证据取 Job condition 与 Failed Pod 数 |
| D5 gang 文案把“全集群可放置数”写成“单节点最多容纳” | 真 bug（口径混淆） | 文案拆分：整组需求、集群空闲、缺口、按节点分布的可放置上限分别表述 |
| D6 Kueue 原因未引用真实配额报错 | 真 bug（有数据没用） | suspend 分支引用 Workload conditions 的 `ExceedsMaxQuota` 原文，并转成中文结论 |
| D7 事件量爆炸且无过滤 | 真 bug | 10 分钟内同 `kind/subject/message/level` 事件合并计数（前端显示 `×N`）；`root` 聚合队列事件过滤 |
| D8 Workload“已分配”与 KPI 口径冲突 | 真 bug（同名不同义） | Workload 卡片标注「预留（QuotaReserved），非节点实占」，字段说明随接口返回 `gpuNote` |
| D9 队列 allocated 与 Pod 快照短暂不一致 | 属采集节奏，非逻辑错 | overview 返回 `snapshotAt`，界面同时显示「数据快照时间」与「页面刷新时间」，避免把跨快照的差值当 bug |
| D10 事件是英文原文 | 真 bug | PodGroup condition 转中文结论：最小可运行集需求、集群空闲、缺口、队列已分配；英文原文保留在 `meta` 可追溯 |
| D11 抢占/回收事件缺因果 | 真 bug | 按受害作业聚合（不再一条 Pod 一条事件），输出「驱逐 N 个 Pod、释放 M 张卡」，并推断 preemptor |
| D12 事件元信息缺失、混入 root | 真 bug | 事件 meta 补 `queue=`；`root` 事件过滤（见 D7） |
| D13 事件重复、无任务聚合 | 真 bug | 同 D7 的合并计数 + 同 D11 的作业级聚合 |
| D14 时间格式三种并存 | 真 bug（一致性） | 前端统一 `fmtTime` → `MM-DD HH:mm:ss`，时间线、列表、详情共用 |

## 二、报告漏掉但更严重的一条

测试过程中新建了 `dept-e`（capability=8，部门为空），此时 **Σcapability = 30 > 集群总卡数 24**。Volcano 的 `deserved` 按 capability 比例分配后再被总卡数压缩，所有队列的份额读数都会失真，而界面上完全没有提示——测试者会以为是控制台算错。

处理：`/api/overview` 增加 `totals.capabilitySum`，当 `Σcapability > 总卡数` 时写入 `warnings`，前端告警条直接显示：

```
队列配额之和 30 张 > 集群总卡数 24 张：份额（deserved）会被按比例压缩，借用/配额读数不再代表真实余量
```

## 三、本轮代码改动

| 文件 | 改动 |
|---|---|
| `backend/reason.go` | 新增 `failed`/`succeeded` 终态；`failedPods`/`jobCondition`/`workloadOf`/`firstQuotaMessage` 辅助函数；suspend 分支引用 `ExceedsMaxQuota`；gang 分支口径拆分；quota 分支删除错误断言；`running` 分支在 `pending>0` 时说明「超出 minMember 的副本在争抢剩余资源」 |
| `backend/events.go` | `Event.Count` + 合并去重；过滤 `root`；`volcano-condition` 中文结论（含“全局够但落不到允许的节点/可用区”这一分支）；抢占/回收按受害作业聚合 + `preemptor` 推断；`gpuOfPod`/`jobNameFromPod`/`sortedKeys`/`queueAllocated` |
| `backend/api.go` | overview 增 `snapshotAt`/`capabilitySum` 与 Σcapability 告警；提交接口按 capability 前置 409（含明细与 hint）；置顶返回 `diagnosis`（缺口、同队列可抢占、跨队列可回收、结论句）；Workload 增 `gpuNote` |
| `backend/web/index.html` | 统一 `fmtTime`；事件 `×N` 合并标记；Workload「预留」标签与 tooltip；顶栏快照时间；置顶 toast 回显诊断；新建队列说明纠正“硬上限”写错；`api()` 错误提示拼接 `hint` |

## 四、实机验证（2026-12-14，同一个集群）

本地 `go test ./...` 通过后，用真实 kubeconfig 启动控制台逐项核对：

```
gpu=24 used=19 capSum=30
warnings: 队列配额之和 30 张 > 集群总卡数 24 张：份额（deserved）会被按比例压缩…
```

置顶 `tc-gang-8`（dept-e，minMember=8）：

```
gap=3 same=0 other=15
仍缺 3 张卡：同队列只能抢 0 张，还需跨队列回收 3 张（h-pin-az1(1 卡)…）；跨队列要走 reclaim，份额不足时才会发生
```

超额提交 `dept-a`（cap=8、alloc=5，提交 2×2 卡）：

```
409  队列 dept-a 额度不足：capability=8，已分配 5，本次需要 4 张（2 Pod × 2 卡）
hint Volcano 的 capability 不构成准入拦截…集群级强拦需要把队列改造成 Kueue 的 ClusterQueue（nominalQuota）
```

事件文案（真实 PodGroup condition 重写后）：

```
tc-fill-c gang 无法满足：最小可运行集需要 6 张卡（minMember=6 × 1 卡/Pod，共 6 个 Pod），集群空闲 5 张，缺 1 张；队列 dept-c（已分配 6 张）
h-pin-az1 gang 无法满足：…集群空闲 5 张（全局够，但空闲卡落不到这个 Pod 允许的节点/可用区上，详见候选节点）；当前 1 个 Pod 已运行、1 个待放置；队列 dept-a（已分配 5 张）
```

## 五、遗留与不改的部分

1. **D3 的根因在 Volcano**：preempt 以 Pod 为单位驱逐，被回收的 gang 作业可能长期处于 1/4。控制台能做的是把它说清楚（本条已做），要做“gang 级原子回收”得改调度器插件，超出原型范围。
2. **D1 的“硬上限”无法在集群侧实现**：Volcano 的 Queue capability 不是准入闸门；真正强拦需要 Kueue `ClusterQueue.nominalQuota`。控制台的 409 是策略层拦截，绕过控制台直接 `kubectl apply` 仍然能超配——这一点已写进 hint，不含糊。
3. **测试残留对象未清理**：`dept-e`、`tc-*`、`h-pin-*` 仍在集群里，所以 Σcapability 仍是 30。要恢复文档口径（8/4/6/4），删掉 dept-e 即可。