# 05 · 运维手册（跑起来、坏了好、改参数、被 review 时看哪里）

## 1. 前置条件

| 依赖 | 版本 | 说明 |
|---|---|---|
| Docker | 24+ | kind 需要；Linux 上要把当前用户加进 docker 组（实机部署时服务器已装 29.10.2） |
| kind | 0.31.0（实测版本） | 起集群；清单兼容 0.22+ |
| kubectl | 1.28+ | |
| helm | 3.12+ | 装 Volcano |
| go | 1.22+ | 编译后端（`GOTOOLCHAIN=local` 亦可） |
| python3 | 任意 | 仅 `build.sh` 用来 patch `factory.go`（幂等注入） |

内存/磁盘：kind 三个 worker 约需 4 GB 内存、8 GB 磁盘（含镜像）。

## 2. 常用命令

```bash
make up                 # 起环境（幂等，可重复执行）
make demo               # A~J 全流程（交互式）
bash scripts/demo.sh c  # 单段
make status             # 当前队列/作业/空闲卡
make tdm-on|tdm-close|tdm-off
make plugin             # 只重建带插件的 scheduler 镜像（改了插件代码后）
make check              # 不依赖集群：vet + 编译 + fake apiserver 端到端自测
make down               # 销毁集群，保留构建缓存
```

`make check` 跑的是 `backend/localtest_test.go`：用 client-go 的 fake clientset 造一份「已经调度完」的
集群状态（节点 24 卡、队列 8/4/6/4、若干 Pending 作业），然后驱动真实后端跑完整链路，断言数字与四类
排队原因；产物在 `_build/local-test/`（`overview.json` + `report.txt`）。它能在任何装了 Go 的机器上跑，
Windows 也行，是新环境「先确认代码没问题」的第一道关口。本次交付时跑出来的那份响应存档在
`docs/evidence/`（`local-test-report.txt`、`local-test-overview.json`），可以直接和现场数字对照。

环境变量（都可覆盖）：

| 变量 | 默认 | 作用 |
|---|---|---|
| `CLUSTER` | `gpu-pool` | kind 集群名 |
| `VOLCANO_VERSION` | `v1.12.0` | 插件编译与镜像的 Volcano 版本 |
| `VOLCANO_CHART_VERSION` | `1.12.0` | helm chart 版本 |
| `KUEUE_VERSION` | `v0.21.1` | Kueue manifests 版本 |
| `CONSOLE_ADDR` | `:8080` | 控制台监听地址 |
| `INTERACTIVE` | `1` | `demo.sh` 每段是否等回车（`0` 表示一路跑完） |

## 3. 故障排查

| 现象 | 排查 | 处理 |
|---|---|---|
| `up.sh` 卡在「等待 3 个 worker Ready」 | `docker ps`、`kubectl get nodes -o wide` | 资源不足（内存 < 4G）时减少 worker 数：改 `deploy/kind/cluster.yaml` 后 `make down && make up` |
| 节点没有 `nvidia.com/gpu` | `kubectl -n kube-system logs ds/fake-gpu-plugin`；`kubectl describe node <n> \| grep -A5 Allocatable` | plugin 未注册：确认 hostPath 挂载存在、kubelet 未禁用 DevicePlugins；注册是幂等的，重启 DaemonSet 即可 |
| 调度器 CrashLoop，日志 `plugin zoneaware not found` | `kubectl -n volcano-system get deploy volcano-scheduler -o jsonpath='{.spec.template.spec.containers[0].image}'` | 用了官方镜像。`make plugin` 后 `up.sh` 会自动替换镜像；手工修：`kubectl -n volcano-system set image deploy/volcano-scheduler '*=gpu-console/volcano-scheduler:v1.12.0-zoneaware'` |
| 队列全 Pending，`kubectl get queue` 看不到 allocated | `kubectl -n volcano-system logs deploy/volcano-scheduler \| grep -i error` | 常见是 scheduler 配置里 actions 缺 `enqueue`，或 Queue 处于 Closed；控制台 F 段会直接告诉你原因 |
| 控制台 503 / 白屏 | `.run/console.log`、`curl -s localhost:8080/api/meta` | 后端拿不到快照：kubeconfig 路径错或 RBAC 不足；后端会保留上一次快照并在页面顶部报错 |
| `demo.sh d` 没看到 reclaim | `kubectl -n gpu-pool get vcjob d-reclaim -o yaml \| grep -A3 status` | 确认 `d-reclaim` 确实是 starving（PodGroup 有 `Unschedulable`，且集群没有物理空闲卡）；再看被回收队列是否 `reclaimable: true` |
| TDM 段驱逐不动 | `journalctl -u gpu-console -n 100`、`curl -s localhost:8080/api/audit \| grep tdm-evict` | 分两层看：①准入层——窗口是否真的过期（改 configmap 后必须重启 scheduler）、Pod 是否带 `preemptable: "true"`；②驱逐层——控制台进程是否在跑（驱逐由 `backend/tidewatch.go` 执行，进程停掉就只剩关闸），再看该节点是否带 `volcano.sh/revocable-zone` 标签 |
| Kueue 作业一直 suspend | `kubectl -n gpu-pool describe workload <name>` | 配额不足（正常排队）或 `LocalQueue` 名字写错；`kubectl get clusterqueue cq-gpu-platform -o yaml` 看 `status` |

## 4. 改参数

- **加卡/减卡**：改 `deploy/fake-gpu/daemonset.yaml` 的 `--count=`，同一节点重启该 Pod 即生效
  （kubelet 会更新 allocatable，不会漂移）。
- **加节点**：**线上（k3s 云主机）直接加机器后打标签**，做法见下面「给节点打标」那条，
  不要照本地 kind 的 `deploy/kind/cluster.yaml` 走——那份清单只用于本地起一套复现环境，
  线上的节点是独立主机注册进来的，改 kind 清单对线上没有任何作用。打完标签记得同步核一遍
  `ΣnominalQuota ≤ 总卡数`。
- **改队列配额**：配额只住在 `deploy/kueue/10-resource-flavor-and-cq.yaml` 的 `nominalQuota`
  （gpu/cpu/memory 三样一起改，cpu=配额×4、memory=配额×16Gi）；Volcano 队列**不要**再写 `capability`
  （它只认本队列已分配、不理解 cohort 借用，实测会把已准入的作业永久挡在 `Inqueue`）。
  改完 `kubectl apply`，Kueue 立即按新额度判准入，已在跑的作业不会被立刻驱逐。
  控制台「改配额」同样只写 Kueue，并顺手抹掉队列上历史遗留的 `capability` / `guarantee`。
- **临时冻结队列**：只写一处——`ClusterQueue.spec.stopPolicy=Hold`（解冻回 `None`）。别再顺手改 Volcano
  `Queue.status.state`：两把锁不同步时会出现"页面显示冻结、Kueue 照样发配额"（或反过来）。冻结下作业
  仍然可以提交，只是停在准入前、不创建 Pod。
- **看操作记录**：控制台侧栏「操作记录」（`/audit.html`，接口 `GET /api/audit?limit=`）。
  前端动作不再进「调度事件」；队列状态变化本身也不再进（事件只留 PodGroup 相关），所以冻结在事件页是 0 条，
  只看得到操作记录。作业因冻结卡在准入前的表现是「任务队列」页 Pending + 任务详情里的 `Suspended`。
  落盘文件由 `-audit-log` 指定，线上是 `/var/log/gpu-console-audit.log`（JSON Lines，一行一条）：
  `tail -f /var/log/gpu-console-audit.log`、`jq -c 'select(.action=="freeze")' …` 都能直接用。
  轮转交给 logrotate（`logrotate` 只管按大小切割，程序每次都是 append 打开句柄，切完需
  `systemctl restart gpu-console` 或配 `copytruncate`）。
- **改插件权重**：`deploy/volcano/scheduler-configmap.yaml` 的 `zoneaware.zoneWeight/networkWeight`，
  改完 `kubectl -n volcano-system rollout restart deploy/volcano-scheduler`。
- **改 TDM 时间窗**：同上的 tdm 段（`HH:MM-HH:MM`），改完需重启 scheduler；`scripts/tdm.sh` 里的
  `apply_conf` 是可直接复用的写法。
- **给节点打标（换主机名/新节点必做）**：卡位页的机型、zone、network 三列全部来自节点标签，
  新注册的节点不会继承任何手打标签，不补就会显示「未标注」，zoneaware 的亲和与打分也一起失效：

  ```bash
  kubectl label node gpu-node-01 topology.zone=az1 network.class=rdma instance-type=Ascend-910B-64G
  kubectl annotate node gpu-node-01 gpu-console/model="Ascend 910B 64G"
  # gpu-node-02 同 az1/rdma，gpu-node-03 是 az2/tcp（对应原型里的三台节点）
  ```

  机型为什么放注解：label 的 value 只能是字母数字和 `-_.`，「Ascend 910B 64G」带空格写不进去，
  所以 `gpu-console/model` 注解是**展示名**（优先级最高），label 只是兜底。
- **卡位图全是 #1 开始连续亮**：说明节点注解 `gpu-pool.fake/alloc` 没写进来，控制台退回"按请求数顺序填充"。
  正常现象是卡位经常从中间开始亮、且不连续（那就是真实 deviceID）。排查顺序：

  ```bash
  kubectl get node gpu-node-01 -o jsonpath='{.metadata.annotations.gpu-pool\.fake/alloc}'
  kubectl -n kube-system logs ds/fake-gpu-plugin --tail=20   # 看 "allocations -> node/..." 或报错
  kubectl get clusterrole fake-gpu-plugin -o yaml            # 需要 nodes 的 get/list/patch
  ```
  常见原因：`serviceAccountName` 漏了（默认 SA 没有 patch 权限）、节点上没有 `/var/lib/kubelet/pod-resources`、
  或者 agent 没拿到 `NODE_NAME`（此时进程只做 device plugin，不写注解，日志里没有 `allocations ->` 行）。
- **换主机名后的幽灵节点**：Node 名字不可改，重新注册就是新建对象，旧对象会以 `NotReady`
  留在集群里、`capacity` 里的卡还在，控制台会把它从卡池剔除并告警；确认上面没有业务后
  `kubectl delete node <旧名字>` 清掉。

## 5. 安全与权限

- 控制台以**本地进程 + kubeconfig** 方式运行，权限等于该 kubeconfig 的用户（kind 默认 cluster-admin）。
  要上生产，最小权限清单为：`get/list/watch` nodes/pods/events/queues/podgroups/vcjobs/jobs/workloads/
  clusterqueues/localqueues，外加 `create` podgroups/jobs（提交作业）、`patch` podgroups/jobs/queues/
  clusterqueues（置顶、冻结、改配额）与 `delete` pods（驱逐）。
- 控制台没有登录与会话（作业明确不要求）；暴露到公网前必须加反向代理鉴权。
- 演示用的 `busybox` 镜像与容器里的 `sleep` 是为"任务真跑起来"服务的，不带任何业务逻辑。
  **执行时长是提交参数**（`POST /api/jobs` 的 `duration`，单位秒，默认 120，上限 86400），
  提交表单里也能填；值会写进 Job 注解 `console.duration`，`kubectl describe` 一眼可见。
  跑完容器正常退出，作业变 `Completed`，卡位自动归还——不要再写死长时长，否则演示作业会一直占卡。

## 6. Code Review 指引（按 importance 排序）

| 文件 | 看什么 |
|---|---|
| `scheduler-plugin/zoneaware/zoneaware.go` | `AddNodeOrderFn` 的打分逻辑（`preferred-zone` / `preferred-network` 两个注解的加权与 revocable 扣分）；**注意插件只做软偏好打分，硬约束靠 `nodeSelector`、由 predicates 过滤**，插件里没有"硬约束"分支 |
| `scheduler-plugin/zoneaware/build.sh` | 为什么必须 in-tree 编译；`factory.go` 的幂等 patch 是否稳 |
| `backend/reason.go` | 12 个原因码的判定顺序与 evidence 的出处；`candidateNodes` 目前**只判 `nodeSelector`**（`nodeAffinity`/taints 未解析，属已知限制，见 `01` §5） |
| `backend/api.go` | 视图模型如何把 Volcano 的 `allocated/deserved` 映射成 borrowed/lendable（推导值）；三个写接口的安全边界 |
| `backend/kube.go` | 快照采集的字段与错误处理；卡数解析（`quantityGPU`）对 `nvidia.com/gpu` 的处理 |
| `backend/events.go` | 四源事件的合并、去重、环形缓冲；队列签名 diff 的口径 |
| `backend/audit.go` | 操作记录与调度事件为什么分开；`plainText()` 去标签、JSON Lines 落盘、环形缓冲 500 条 |
| `deploy/fake-gpu/main.go` | device plugin 协议实现（Register / ListAndWatch / Allocate） |
| `scripts/up.sh` | 幂等性、失败时的提示质量 |
| `docs/02-prototype-gaps.md` | 诊断是否“有据可依”（每条都要能 `kubectl` 验证） |

## 7. 交付自查清单

**已能勾的（有实机或本地自测证据）**

- [ ] `make up` 在干净机器上一次通过（首次 6~10 分钟）
- [ ] `bash scripts/demo.sh all` 每段都有可复制的验证命令 + 可见输出
- [ ] 控制台每个数字都能在 `kubectl` 里对上（抽查队列 allocated、节点剩余卡、作业状态）
- [ ] 队列超额时其他队列不受影响（C 段）
- [ ] 借用与回收有一次完整往返（D 段）
- [ ] minMember=4 在 2 卡空闲时全 Pending（E 段）
- [ ] 12 个原因码中可触达的各类都有证据（F 段；`suspend`/`orphan` 见 J 段与 `07`；`failed`/`succeeded` 由终态作业触发）
- [ ] 置顶/驱逐/冻结三项现场可演示（G 段）
- [ ] Kueue 准入但 Pod 未起时配额确实被占用（J 段 Q1）
- [ ] `Scheduler/Scheduler/index.html` 未被修改（`git diff --stat` 无该文件）

**待补证据（现在勾不上，别在汇报里说成已完成）**

- [ ] 插件日志能看到 `zoneaware`，落点符合 annotation 偏好（H 段）——需先构建自建调度器镜像，见 `09` §7
- [x] TDM 窗口切换时能观察到分批驱逐 + 重建（I 段）——2026-12-17 控制台侧驱逐版复测：关窗后 ≤10 秒删 Pod、作业回 Pending、重开自动 Running，调度器零重启；见 `04` §5.1