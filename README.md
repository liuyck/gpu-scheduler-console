# GPU 算力池调度控制台（K8s + Volcano + Kueue）

把 `Scheduler.zip` 里的原型（index.html + README）做成**数据全部来自真实集群**的调度控制台：
Go 后端每 2 秒抓一次 K8s/Volcano 状态，前端只渲染后端给的数字；**原型 index.html 一行没改**。

配套一套可复现的演示环境：kind 起 3 个 worker + 自研假 GPU device plugin（每台 8 卡）+ Volcano（含自研
`zoneaware` 调度插件）+ Kueue，跑完作业 README 里的 A~J 十个模块。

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
  kube.go                   客户端 + 快照采集（nodes/pods/queues/vcjobs/podgroups/workloads）
  api.go                    视图模型 + HTTP handler（含置顶/驱逐/冻结三个写操作）
  reason.go                 四类排队原因分类器（带证据链）
  events.go                 事件时间线（快照 diff + 原生 Event 归并）
  web/index.html            真实数据前端（未修改原型文件）
deploy/
  kind/cluster.yaml         1 control-plane + 3 worker，打 topology.zone / network.class 标签
  fake-gpu/                 假加速卡 device plugin（DaemonSet，每节点 8 个 nvidia.com/gpu）
  volcano/                  scheduler 配置（含 zoneaware + tdm）+ PriorityClass
  kueue/                    ResourceFlavor / ClusterQueue / LocalQueue / 两个演示作业
  queues.yaml               4 个部门队列（capability 8/4/6/4）
  demo/                     A~J 各段用的作业清单
  tdm/                      可撤销（preemptable）训练作业
scheduler-plugin/zoneaware/ 自定义 Volcano 插件（nodeOrderFn 打分）+ 构建脚本 + Dockerfile
scripts/                    up.sh / down.sh / demo.sh / tdm.sh / lib.sh
docs/                       设计文档（架构、原型诊断、A~J 逐模块、Kueue 与 TDM、运维手册）
Scheduler/                  原始作业包（index.html + README.md），只读参考
```

---

## 3. A~J 怎么被覆盖的

| 模块 | 要求 | 实现位置 | 一键验证 |
|---|---|---|---|
| A | ≥2 工作节点、加速卡、任务真跑、数量不漂移 | kind 3 worker + `deploy/fake-gpu`（device plugin 注册 8 卡/节点） | `demo.sh a` |
| B | 业务负载由 Volcano 而非默认调度器调度 | 所有作业 `schedulerName: volcano`，Pod 由 PodGroup 承载 gang | `demo.sh b` |
| C | 4 队列 8/4/6/4，超额只排队 | `deploy/queues.yaml` + proportion 插件 | `demo.sh c` |
| D | 借用与回收完整往返 | `demo/06-d-borrow-base.yaml`（借满 24 卡）→ `demo/07-reclaim.yaml`（触发 reclaim） | `demo.sh d` |
| E | minMember=4 仅 2 卡空闲时全 Pending | `demo/09-fill-22.yaml` + `demo/03-gang-pending.yaml` | `demo.sh e` |
| F | 4 类排队原因区分 | `backend/reason.go` + 控制台「排队原因」弹窗（附证据） | `demo.sh f` |
| G | 置顶 / 驱逐 / 冻结真实生效 | `backend/api.go` 三个写接口，直接 patch PodGroup / 删 Pod / patch Queue | `demo.sh g` |
| H | 自定义插件一个打分钩子生效 | `scheduler-plugin/zoneaware`（zone 60 + network 40，可撤销节点 -50） | `demo.sh h` |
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

---

## 5. 环境与限制（如实说明）

- 这套东西的**集群行为**（kind + Volcano + Kueue）是在 Linux 上跑的，交付前本机（Windows，无 Docker、
  未启用虚拟化）无法起 kind，因此集群侧的实测需要在 Linux 机器上执行 `make up`；本文档中标注
  「预期输出」的地方即为需要在现场核对的部分。
- 已经在本机验证过的部分：后端与 device plugin 的 `GOOS=linux` 编译、`zoneaware` 插件在 volcano
  v1.12.0 源码树内的编译（含完整 `volcano-scheduler` 二进制产出）、以及 Volcano 1.12 源码里
  `factory.go` / `framework` / TDM 参数与注解的真实语义（按源码核对，不凭记忆）。
- **本机自测（不需要集群、不需要 Docker）**：`make check` 会跑 `backend/localtest_test.go`——用 client-go
  的 fake apiserver 把 `deploy/` 里的真实清单灌进去，再跑真实后端（真实 YAML 解析 → 真实快照聚合 →
  真实 HTTP 路由 → 真实原因分类器），断言「4 节点 / 24 卡 / 已用 22 卡 / 4 队列 capability 8·4·6·4 /
  四类排队原因各自命中 / 全部接口 200」，并把一份真实响应落到 `_build/local-test/overview.json`。
  这条自测抓出过一个真 bug：Queue 的 `capability/allocated/deserved` 之前用 `unstructured.NestedInt64`
  直读，而 apiserver 存的是 Quantity 字符串，真集群里会静默读成 0（已改为统一的 `nestedInt64`）。
  它验证的是**控制台这一侧**的代码，不能替代集群侧 A~J 的实测。
- 版本锁定：Volcano `v1.12.0`（源码 + 镜像 + chart 三者对齐），Kueue `v0.21.1`，K8s 由 kind 决定（1.31）。
  插件与 scheduler 版本强耦合，升级要走 `VOLCANO_VERSION=x.y.z make plugin` 重新编译验证。

---

## 6. 常见问题

- **控制台打开是空白/接口 503**：`.run/console.log` 看后端有没有拿到快照；`kubectl get nodes` 是否可用。
- **节点没有 nvidia.com/gpu**：`kubectl -n kube-system logs ds/fake-gpu-plugin`，确认挂了
  `/var/lib/kubelet/device-plugins` 且 kubelet 未开启 `DevicePlugins=false`。
- **调度器起不来说 plugin not found**：用了官方 scheduler 镜像。必须 `make plugin` 后用
  `gpu-console/volcano-scheduler:v1.12.0-zoneaware` 覆盖 deployment 镜像（`up.sh` 会自动做）。
- 更多见 `docs/05-runbook.md`。