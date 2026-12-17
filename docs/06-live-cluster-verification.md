# 06 · 真集群实机验证记录（不是 kind，是真环境的 k3s 三节点）

> **历史记录提示**：本文是 2026-12-13 第一轮实机验证的原始快照，其中的 `spec.guarantee` 读数（4/2/3/2）、
> "低于 guarantee 才触发 reclaim"的描述、以及"配额只有 `capability` 一个数字"这句**都已作废**——
> 后续改成 Kueue `nominalQuota` 管准入、Volcano 不写 `capability`，且第四版删了 `borrowingLimit`，
> 见 `01-architecture.md` §4 与 `03-modules-a-to-j.md` D 段。节点名（`work01/work02`）也在 12-15
> 换主机名后重建为 `gpu-node-01/02/03`，标签按 `docs/05` §4 重打。
> TDM 部分（本文说"仅设计"）已于 2026-12-16 实测通过，见 `docs/04` §3.1 与 `docs/10` 第 13 条。

这份文档记录的是「把设计放到一台别人给的、预装了 Kueue 的 k3s 集群上真跑一遍」的结果。
它和 01~05 的关系是：01~05 是设计口径，这里是实机口径；凡是实机和设计不一致的地方，都在这份里写清楚，
并且已经回改到代码/清单里。

验证环境（对方提供，不是我们搭的）：

| 项 | 实况 |
| --- | --- |
| 发行版 | k3s `v1.37.3+k3s1` |
| 节点 | `k3s-server`（也是 worker）、`work01`、`work02`，各 2C/8G，无 taint |
| 加速卡 | 原生 0 张；用本项目的假 device plugin 投送后 **3 × 8 = 24 张** `nvidia.com/gpu` |
| 已装组件 | **Kueue 预装**（CRD 只 served `v1beta2`）；Volcano 原来没有，本仓库现场安装 `v1.12.0` |
| 接入方式 | kubeconfig 直连 `https://180.184.175.138:6443`，**证书 SAN 不含该公网 IP** |

---

## 1. 准入的第一道坎：证书 SAN 不含公网 IP

第一次连接直接失败：

```
x509: certificate is valid for k3s-server, 10.43.0.1, 127.0.0.1, 172.31.11.166, ::1,
        not 180.184.175.138
```

处理方式是用 `tls-server-name` 覆盖 SNI（**没有** `insecure-skip-tls-verify`，CA 校验仍然生效）：

```yaml
clusters:
- cluster:
    server: https://180.184.175.138:6443
    tls-server-name: 172.31.11.166   # 证书里真实存在的名字
```

这点值得单独写一节，因为面试现场如果给的是公网 IP + 内网证书，90% 的人第一下会卡在这里，
而且最容易的错误做法是加 `insecure-skip-tls-verify: true` 把校验关掉。

---

## 2. 没有 Docker 的情况下怎么投送假 GPU

对方机器上没有 Docker，镜像 build/push 那条路断了。实际走的是「二进制 + ConfigMap 分片」：

1. 把 `deploy/fake-gpu` 交叉编译成 `linux/amd64` 静态二进制（`-s -w`，10.2 MB）；
2. gzip 压缩到 4.0 MB，切成 11 片 × 400 KB，每片 base64 写进一个 ConfigMap（单 ConfigMap 上限 1 MiB）；
3. DaemonSet 的 initContainer 里**逐片 `base64 -d` 解码再 `cat` 拼成 `.gz`**，然后 `gunzip` + `chmod +x`；
4. 主容器 `privileged` 运行，`hostPath` 挂 `/var/lib/kubelet/device-plugins`。

踩过的坑：如果图省事把 11 片 base64 文本直接 `cat` 起来再解码，一定报 `gunzip: invalid magic` ——
每片 base64 自带 `=` padding，拼接后解码必然坏。**必须逐片解码再拼接二进制。**

结果：3 个 `fake-gpu` Pod 全部 Running，`kubectl get nodes` 显示 `nvidia.com/gpu: 8 / 8 / 8`。

---

## 3. 真集群打了我们四次脸（都已在代码里修掉）

这部分是这份文档最有价值的内容：本地 fake clientset 全绿的测试，在真 apiserver 面前暴露了 4 个真 bug。

### 3.1 部门中文名不能当 label 值

```
Queue.scheduling.volcano.sh "dept-a" is invalid:
metadata.labels: Invalid value: "大模型应用部": a valid label must be an empty string or
consist of alphanumeric characters, '-', '_' or '.'
```

- 设计稿把部门名放在 `metadata.labels["console.department"]`，K8s label 的 value 只允许 ASCII slug；
- 回改：label 放 ASCII（`dept-a`），**中文名放 annotation**；后端读的时候 annotation 优先、label 兜底。

### 3.2 `spec.guarantee` 是对象，不是平铺的 ResourceList

```
W1213 unknown field "spec.guarantee.nvidia.com/gpu"
```

- v1.12 的 schema 是 `spec.guarantee.resource.<resourceName>`；
- 平铺写法不会报错，只会**静默丢掉这个字段**——然后保底份额永远读成 0，回收链路整体失真；
- 回改：`queues.yaml` 改成 `guarantee: {resource: {nvidia.com/gpu: N}}`，后端两个层级都兼容。

### 3.3 `deserved` 在 `spec` 不在 `status`，且叶子队列压根不回写

查 CRD 的真实 schema：

```
spec:   affinity, capability, deserved, extendClusters, guarantee, parent, priority, reclaimable, type, weight
status: allocated, completed, inqueue, pending, reservation, running, state, unknown
```

- `status.deserved` 根本不存在，`deserved` 在 `spec` 里；
- 更麻烦的是实测下来 **proportion 只把 deserved 回写到 `root`**（`spec.deserved.nvidia.com/gpu=24`），
  4 个叶子队列的 deserved 一直是空的；
- 后果：如果按「`borrowed = used - deserved`」硬算，所有在跑的卡都会被算成「借用」（dept-a 8 张全算借用，语义错）；
- 回改：`deserved` 为空时用保底份额 `guarantee` 兜底，并在文档里明确这是**推导值**、标注来源。

### 3.4 队列关闭从 `spec.state` 搬到了 `status.state`（而且拦截点提前了）

- CRD 里已经没有 `spec.state`，patch 它会被当 unknown field 静默丢弃，看起来"操作成功但没生效"；
- 正确做法是 patch `status` 子资源：`{"status":{"state":"Closed"}}`；
- **行为变化**：v1.12 把队列状态校验从 Pod 创建提前到了 PodGroup 创建（准入），
  所以冻结队列后新建作业直接被 webhook 拒绝：

```
admission webhook "validatejob.volcano.sh" denied the request:
can only submit job to queue with state `Open`, queue `dept-d` status is `Closed`
```

也就是说 1.12 上「冻结」的语义是**新任务根本进不来**，而不是「任务停在 Pending 等被归类为冻结」。
控制台的 `frozen` 分类仍然有意义，但覆盖的是「关闭前已存在、还没入队」的残留对象。
这条差异已写进 03 的 F 段。

另外两个顺带修掉的：

- **PodGroup 名不是 job 名**：真实名字是 `<job>-<uid>`，归属关系在 `ownerReferences`。
  按同名匹配会把每个作业在列表里显示两遍（本地 fake 测试里同名，所以没暴露）；
- **Pod 的节点字段取错了**：`podSnapshot.Node` 误取了 `p.Name`，导致节点视图的卡位全是空的、作业的 nodes 列显示成 Pod 名。

---

## 4. A~J 实机结果

调度器配置说明：自定义 `zoneaware` 插件需要自建镜像，而现场没有 Docker，所以现场配置里剔除了它
（actions: `enqueue, allocate, backfill, preempt, reclaim`；tier1 `priority/gang/conformance`；
tier2 `overcommit(1.0)/drf/predicates/proportion/nodeorder`）。

| 模块 | 场景 | 实机结果 |
| --- | --- | --- |
| A | 基线负载 | 6 个 vcjob 共 16 卡全部 Running，控制台读数 `总 24 / 已用 16 / 空闲 8` |
| C | 配额硬上限 | `train-multimodal`（2 Pod × 4 卡 = 8 卡）进 Pending，原因码 `quota`：「capability=8，已分配 8，这个作业整组需要 8 张，放不下」 |
| E | gang 调度 | 先填到 22/24，再提 4 Pod 的 gang 作业 → 4 个 Pod 全 Pending，原因码 `gang`：「整组需要 4 张卡，集群只有 2 张空闲」 |
| F-1 | 亲和性 | `nodeSelector: topology.zone=az3` → Pending，原因码 `affinity`（不是笼统的"资源不足"） |
| F-2 | 队列冻结 | 关闭 `dept-d` 后提交被 webhook 拒绝；已在跑的 `feature-store` 不受影响，控制台队列状态显示 `Closed` |
| D | 借出 → 回收 | `06` 造出 24/24 全满（dept-c 用 6 张、其中 3 张是借的）→ `07` 提 dept-d 3 卡 → dept-c 被回收掉 3 个 Pod（每个 1 卡，6→3）、`d-reclaim` 3 个 Pod 全部 Running |
| G | 手动干预 | 控制台「置顶」把 `ocr-batch-01` 提到 `gpu-urgent` → Volcano 下一轮真的抢占：`train-llm-01`（6 卡）被驱逐并回到 Pending |
| J | Kueue 准入 | `kueue-infer-4p`（4×2=8 卡 = 配额上限）被准入，4 个 Pod 交给 Volcano 放置成功；`kueue-overquota`（16 卡）Workload 拿不到 flavor 分配、Job 一直 `suspend: true`、**集群里连 Pod 都不存在** |
| H | zoneaware 打分 | **2026-12-16 已验证**：`test-h.sh` 四用例（软偏好 az2 / 软偏好不存在的 az9 仍调度成功 / 偏好 rdma / `nodeSelector` 锁 az2）全部符合期望，日志有 `zoneaware: task … placed on node …` 打点。旧 kind 集群那次记录见 `09` §7 |
| I | TDM 借出/驱逐 | **2026-12-17 已实机**：`test-tdm.sh` A→B→C 全绿；越窗驱逐改由控制台 `tidewatch` 执行后复测，关窗 ≤10 秒删 Pod、作业回 Pending、重开自动 Running，调度器零重启（见 `04` §5.1；本文下方 §5 是 12-16 的旧快照） |

模块 G 那次抢占是这次验证里最有说服力的一条：控制台点一下 → 改 `priorityClassName` → Volcano 触发抢占 →
一个 6 卡的 `train-llm-01` 真的被赶走。这不是前端画的动画，是集群里 Pod 真的换了。

> 后续修正（Kueue 接入之后）：抢占的判据已经变成 Kueue 的 `Workload.spec.priority`，
> 而 `PodGroup` 根本没有 `spec.priority` 字段（CRD 只有 `priorityClassName`），
> batch Job 的 `spec.template` 也不可变。上表 G 行的机制描述以 `docs/01` §手动干预 为准。

截图/证据：

- `docs/evidence/live-overview.json`：控制台 `/api/overview` 在真集群上的原始返回（队列账本、事件流、节点卡位）；
- `docs/evidence/local-test-report.txt`：无集群环境的端到端自测报告（fake clientset）。

---

## 5. 两个当时没能实机跑通的模块（H、I 均已补齐）

### H · zoneaware 自定义插件 → **2026-12-16 已补齐实机证据**

- 早期这台服务器没有 Docker / 镜像仓库，编不出带插件的 scheduler，配置里只能剔除 `zoneaware`；
- 后来用 `scheduler-plugin/zoneaware/build.sh` 打出 `v1.12.0-zoneaware2` 推到内网仓库
  `172.31.11.166:5000`，configmap 以 `zoneWeight=100 / networkWeight=100` 加载，插件生效；
- 三节点集群（`gpu-node-01/02=az1·rdma`、`gpu-node-03=az2·tcp`）上跑
  `REG=172.31.11.166:5000 bash scheduler-plugin/zoneaware/test-h.sh`，四用例全过：
  偏好 az2 → `gpu-node-03`；偏好不存在的 `az9` → 仍调度成功（证明只打分不过滤）；
  偏好 rdma → 落 rdma 节点；`nodeSelector` 锁 az2 → `gpu-node-03`；
- 每次放置有 `zoneaware: task <ns>/<pod> placed on node <node>` 日志（`zoneaware.go:109`）；
- 完整记录见 `03` 模块 H 与 `09` §7。

### I · TDM（借出可撤销 zone）→ **2026-12-16/17 已补齐实机证据**

> 下面的段落是 12-16 当天的原始记录，保留以说明当时的阻塞原因；结论已被后续实测覆盖：
> 12-16 用 `test-tdm.sh` 跑通单区 A→B→C；12-17 又发现"越窗不驱逐"的根因（TDM 的 victimsFn
> 只报候选，执行者 `shuffle` 不在 actions 里），最终把驱逐挪到控制台 `backend/tidewatch.go`，
> 关窗 ≤10 秒删 Pod、作业回 Pending、窗口重开自动恢复，调度器 `restartCount` 全程为 0。
> 详见 `04` §5.1 与 `10` 坑二。

- 现场配置也没启用 `tdm` 插件，原因是时间窗口与演示时刻冲突：
  设计里 `gpu-infer-pool: 20:00-08:00`，而验证发生在 16~17 点，
  一旦启用，az1 的两台机器会立刻对所有任务关闭，把整个演示环境打瘫；
- 复现路径是现成的：`bash scripts/tdm.sh on`（按当前时刻借出）→ `bash scripts/tdm.sh close`（模拟窗口关闭看驱逐）；
  真集群上需要额外给节点打 `volcano.sh/revocable-zone` 标签；
- 这块当天的状态是只有本地逻辑自测、**没有真集群证据**；12-16/17 的实测已补齐（见本节开头与 `04` §5.1）。

---

## 6. 复现这份验证的命令清单

```bash
# 1) 装 Volcano（版本固定 1.12.0，配置里暂不含 zoneaware/tdm）
kubectl apply -f https://raw.githubusercontent.com/volcano-sh/volcano/v1.12.0/installer/volcano-development.yaml
kubectl -n volcano-system create configmap volcano-scheduler-configmap \
  --from-file=volcano-scheduler.conf=deploy/volcano/scheduler-configmap-live.conf

# 2) 投送假 GPU（有 Docker 的话直接 make image + kubectl apply，没有就走 ConfigMap 分片，见本文第 2 节）
kubectl apply -f deploy/fake-gpu/daemonset.yaml

# 3) 队列 + 优先级
kubectl apply -f deploy/volcano/priorityclasses.yaml
kubectl apply -f deploy/queues.yaml          # 注意 guarantee 的嵌套结构、label 用 ASCII

# 4) 控制台（连真集群时记得 kubeconfig 里加 tls-server-name）
cd backend && go build -o ../_build/console . && ../_build/console -kubeconfig ~/.kube/config -addr :8080

# 5) A~J
kubectl apply -f deploy/demo/01-baseline.yaml
kubectl apply -f deploy/demo/02-quota-pending.yaml
kubectl apply -f deploy/demo/06-d-borrow-base.yaml && kubectl apply -f deploy/demo/07-reclaim.yaml
kubectl apply -f deploy/kueue/10-resource-flavor-and-cq.yaml   # v1beta2；老集群换回 v1beta1
kubectl apply -f deploy/kueue/20-local-queue.yaml && kubectl apply -f deploy/kueue/30-demo-job.yaml
```

---

## 7. 一句话总结

设计稿里最容易被质疑的三件事——「借出去的卡能不能收回来」「冻结到底是拦新任务还是停老任务」
「Kueue 和 Volcano 是不是在抢同一件事」——在真集群上都有了可复现的答案；
同时真集群也证明了：**只有在真的 apiserver 面前，label 校验、CRD 字段位置、PodGroup 命名这些细节才会暴露**，
这类 bug 靠本地 fake clientset 是测不出来的。