# 01 · 架构与资源账本

## 1. 目标与边界

做的是**一个能对账的控制台**，不是又一个示意图：

- 界面上每个数字都能在集群里找到出处（`kubectl` 一条命令就能对上）；
- 原型里有、而真实系统里不存在的字段，要么用可解释的推导替代并标注，要么明确砍掉（见 `02-prototype-gaps.md`）；
- 三个手动干预（置顶 / 驱逐 / 冻结）必须写真实 API，刷新后状态要能自证。

边界（作业明确不要求的）：不做登录/多租户审批流、不做像素级还原、不自己实现调度器（用 Volcano）。

## 2. 部署拓扑

```
                 ┌──────────────────────────── kind: gpu-pool ────────────────────────────┐
                 │ control-plane                                                            │
                 │  ├─ kube-system/fake-gpu-plugin (DaemonSet) ── 注册 nvidia.com/gpu ×8     │
                 │  ├─ volcano-system: volcano-scheduler（自建镜像，含 zoneaware）            │
                 │  │                 volcano-controllers / volcano-admission                │
                 │  └─ kueue-system: kueue-controller-manager                                │
                 │                                                                          │
                 │  worker-1  topology.zone=az1  network.class=rdma   nvidia.com/gpu: 8      │
                 │  worker-2  topology.zone=az1  network.class=tcp    nvidia.com/gpu: 8      │
                 │  worker-3  topology.zone=az2  network.class=rdma   nvidia.com/gpu: 8      │
                 └──────────────────────────────────────────────────────────────────────────┘
                                     ▲ kubeconfig
                 ┌───────────────────┴────────────────────┐
                 │ gpu-console（Go 单二进制，内嵌前端）     │  :8080
                 │  snapshot 循环 2s → 视图模型 → HTTP API │
                 └────────────────────────────────────────┘
```

为什么控制台跑在宿主机而不是集群里：面试环境只有一台机器，跑在宿主机可以直接用 kind 的 kubeconfig，
少一层镜像构建与 Service 暴露；要上集群时把 `_build/console` 打进镜像、换 `-kubeconfig` 为 in-cluster 即可
（`main.go` 已支持：不传 `-kubeconfig` 就走 in-cluster）。

## 3. 数据流

```
k8s API ──(每 2s)──► kube.go: snapshot()
                      ├─ nodes           : allocatable/used 卡数、labels（zone/net/revocable）
                      ├─ pods            : schedulerName、nodeName、GPU request、owner
                      ├─ volcano Queue   : spec(capability/guarantee/weight/reclaimable/state) + status(allocated/deserved)
                      ├─ VolcanoJob      : tasks/minAvailable/priorityClassName/queue
                      ├─ PodGroup        : minMember、phase、conditions（真正的调度侧状态）
                      ├─ kueue Workload  : 准入结果（QuotaReserved/Admitted）
                      └─ scheduler Pods  : 调度器是否存活 + 版本
                              │
                              ├─► reason.go: explain(job)   → 四类原因 + 证据
                              ├─► events.go: diff(prev,cur) → 变化事件（环形缓冲 400 条）
                              └─► api.go: 视图模型（queue/job/node 三层）→ JSON
                                                             │
                                          前端 index.html ◄──┘ 3s 轮询 /api/*
```

**为什么用轮询而不是 watch/informer**：控制台是只读展示 + 低频写操作，2 秒全量快照的实现复杂度和
一致性成本都低于维护一堆 informer；40 个 Pod 的规模下这份开销可以忽略（对象数增长时先改 informer，再谈调大周期）。集群规模上千时需要改成
informer + 增量聚合，这是明确的演进点。

## 4. 资源账本：Volcano 队列字段到底什么关系

这是本作业里最容易讲错的一块，先把语义钉死（字段名与 Volcano `v1beta1.Queue.Status` 对齐）：

| 字段 | 来源 | 含义 | 常见误解 |
|---|---|---|---|
| `capability` | Queue.spec | 该队列**能拿到多少上限**（含借来的），硬约束 | 以为是"保底"，其实保底是 guarantee |
| `guarantee` | Queue.spec | 保底份额；reclaim 时不会被压到它以下 | 以为 guarantee 是"独占且必须用满" |
| `deserved` | Queue.status（proportion 插件算） | 当前应得份额：本队列 guarantee + 剩余空闲按 weight 分得的份额，且不超过 capability | 以为等于 capability，或以为是自己填的 |
| `allocated` | Queue.status | 当前实际占用（所有已绑定 Pod 的 GPU 之和） | 以为等于 Running 的 Pod 数×卡数（含 Pending 已预留的情况） |
| `reclaimable` | Queue.spec | 超出 deserved 的部分是否允许被其它队列回收 | 以为它能阻止抢占 |
| `weight` | Queue.spec | 集群有空闲时按权重分配剩余份额 | 以为它压制 guarantee |

本项目的具体配置（集群 24 卡）：

| 队列 | capability | guarantee | 说明 |
|---|---|---|---|
| dept-a 大模型应用部 | 8 | 4 | 训练主力 |
| dept-b 智能计算平台部 | 4 | 2 | gang 型任务（feature 流水线） |
| dept-c 视觉检索部 | 6 | 3 | OCR/检索，经常借用 |
| dept-d 数据平台部 | 4 | 2 | 特征/评估，被回收时的受害者或受益者 |
| default（平台自用） | — | — | Volcano 内置队列，放平台填充负载；**刻意不建第 5 个部门队列**，避免破坏"4 个队列"的要求 |

capability 之和 = 22 < 24，剩 2 卡留给 default。这样设计的好处是：部门队列之间可以互相借，
但**不可能所有部门同时吃满**，平台始终有 2 卡可用（用来跑运维/监控类作业）。

**如果 capability 之和 > 集群总卡数会怎样**：不会报错，也不会崩溃，只是"许诺过热"——每个队列都以为
自己最多能到 8 卡，实际只有 24 卡可分，于是先到先得，后到的队列在 `allocated` 达不到 capability 时
表现为长时间 Pending（原因不是配额不足，而是集群没有空闲卡），控制台会把它归到"集群容量"而不是
"配额不足"，容易误判。实践建议：`Σcapability ≤ 总卡数`（本项目 22/24），`Σguarantee ≤ 总卡数`
一定要满足（本项目 11/24），否则 guarantee 本身就不可能同时兑现。

**borrowed / lendable 为什么要推导**：Volcano 只暴露 `allocated` 与 `deserved`，没有"借了多少"这个字段。
控制台的规则是：

```
borrowed = max(allocated - deserved, 0)     # 我现在用的比应得的多 → 多出来的是借的
lendable = max(deserved - allocated, 0)     # 我应得但没用满 → 可被别人借走的量
```

前端在这两个数字旁边标「推导」，鼠标悬停给出公式。**不装作这是调度器的事实**，这是本项目的原则之一。

## 5. 排队原因分类器

`backend/reason.go` 按固定优先级判定，先命中先返回，每条都带 `evidence` 列表（前端弹窗直接展示）：

0. **已调度**：任务已经在跑（`phase=Running` 或 `running >= minMember`）→ 直接给"已调度"，不参与排队归因。
   这一条必须排在最前：否则队列一冻结，正在跑的任务也会被标成"队列冻结"，把"冻结不影响已运行任务"讲反；
1. **队列冻结**：`Queue.spec.state == Closed` → 新任务进不了 enqueue，与资源无关；
2. **亲和性不满足**：`nodeSelector` / nodeAffinity 在现有节点里**没有任何候选**（逐节点匹配后统计候选数 = 0）；
3. **gang 无法满足**：`minMember × 每 Pod 卡数 > 集群空闲卡数`，或单节点最大可容纳 Pod 数 < minMember；
4. **配额不足**：`queue.status.allocated >= capability`（含其他队列已借走的份额）；
5. 都没命中 → `Waiting`（等待下一轮调度，通常是碎片导致的短暂等待）。

顺序是有讲究的：冻结和亲和性是**确定性不可调度**，gang 和配额是**容量问题**，先报确定性原因才不会让人
去扩容。另外分类器会读 `PodGroup.status.conditions` 的 reason/message 作为佐证——Volcano 自己给出的
原因优先于我们的推断，推断只用来补"为什么"。

## 6. 事件时间线

Volcano 没有事件流 API，所以时间线由三路合并（每条事件都带 `source` 标注来源，前端用不同颜色区分）：

| source | 来源 | 例子 |
|---|---|---|
| `console-diff` | 每轮快照与上一轮 diff | "train-llm-01 从 Pending 变为 Running"、"dept-c 的 allocated 6→3" |
| `k8s-event` | 原生 `events.k8s.io`（限定 namespace + involvedObject） | "FailedScheduling: 0/4 nodes are available…" |
| `volcano-condition` | PodGroup/Queue 的 condition 变化 | "Unschedulable: queue resource not enough" |
| `console-action` | 本控制台发起的写操作 | "把 g-low-2 置顶到 gpu-urgent" |

控件侧的三个写操作也走真实 API（`docs/03` 的 G 段有完整对照）：

| 操作 | 真实动作 | 为什么这样做 |
|---|---|---|
| 置顶 | patch `PodGroup.spec.priority` + `VolcanoJob.spec.priorityClassName` | 只改前端排序没有任何意义；Volcano 每轮 session 会按优先级重排 |
| 驱逐 | 删除该作业的 Pod（label `volcano.sh/job-name`） | 由 VolcanoJob controller 重建 Pod 并重新排队，等价于运维手工"踢一下" |
| 冻结 | patch `Queue.spec.state = Closed` | 这是 Volcano 原生语义：拦新任务，不动已在跑的 |

## 7. 卡位（slot）模型

原型里每台机器画 8 个卡位，用颜色区分 used/reserved/fault。真实系统里：

- K8s 只知道"这台节点还剩几张卡"，**不知道用了第几张卡**（没有物理 index 的语义）；
- 所以控制台按"Pod 请求卡数顺序占位"生成逻辑槽位，槽位编号是**逻辑序号，不是物理 GPU index**，界面
  有 tooltip 说明；
- `fault` 槽位只在 `Node.Ready == False` 时出现（节点 NotReady 时把空闲槽位标成故障色），
  原型里那种"某张卡坏了"的状态 K8s 默认不建模（要真做需要 GPU 健康检查 + 自定义资源）。

## 8. 前端约束

作业要求"不得修改原型 index.html"。执行方式：**原型文件原样留在 `Scheduler/Scheduler/index.html`**，
后端把前端放在 `backend/web/index.html`，复用了原型的视觉语言（配色、卡片、队列条、卡位网格）和交互
（点任务看详情、点队列看配额）但数据结构全部替换为 API 返回。`//go:embed web` 打包进单二进制，
所以部署时只有一个文件。

## 9. 失败与降级

- **快照失败**（apiserver 不可达 / RBAC 不足）：保留上一份快照继续服务，顶部 banner 显示错误时间和原因，
  不返回空数据（空数据会被误读成"集群空了"）。
- **写操作失败**：把 API 返回的错误原样透出到前端 toast，同时在事件流里记一条 `err`，不做乐观更新。
- **Kueue 未安装**：`Workloads` 为空时不影响其它功能，只在 J 段相关视图显示"未检测到 Kueue"。
- **Volcano 未安装**：Queue/PodGroup 相关接口返回空集合并提示，避免整个控制台挂掉。