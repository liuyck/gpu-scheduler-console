# 09 部署问题记录（控制台 → 180.184.175.138）

按发生顺序记录。每条包含**现象 / 根因 / 处理 / 结论**，方便下次部署直接绕过。
带 ✅ 的是本次已解决，带 ⚠️ 的是遗留风险或未完成项。

---

## 汇总表

| # | 问题 | 类型 | 状态 |
|---|---|---|---|
| 1 | Windows 私钥 ACL 过宽，ssh 拒绝加载 | 环境 | ✅ 已解决 |
| 2 | 服务器无 docker / go / git，`make up` 跑不起来 | 环境 | ✅ 换方案 |
| 3 | 服务器已有 k3s 集群，`up.sh` 会重复造 kind 集群 | 方案 | ✅ 规避 |
| 4 | k3s admin kubeconfig 指向 `127.0.0.1:6443` | 配置 | ✅ 已解决 |
| 5 | PowerShell 里把带反斜杠的 `jsonpath` 拼进 ssh 命令被转义破坏 | 工具链 | ✅ 已解决 |
| 6 | 控制台先于 apiserver 启动会 `Fatal` 退出 | 可靠性 | ✅ 已解决 |
| 7 | `volcano-scheduler` 仍是官方镜像，`zoneaware` 插件未加载 | 能力缺口 | ⚠️ 未解决 |
| 8 | 集群遗留 `Failed` Job 与 `Unknown` Pod，控制台显示告警 | 数据 | ⚠️ 待清理 |
| 9 | 控制台无鉴权且监听公网 `0.0.0.0:8080`，带写接口 | 安全 | ⚠️ 高危 |
| 10 | `systemd append:` 日志不轮转 | 运维 | ⚠️ 建议加 logrotate |
| 11 | 公网端口放通依赖云安全组，不在系统内可见 | 网络 | ✅ 已确认 |
| 12 | `go.dev` 不可达，Go 官方包下不下来 | 网络 | ✅ 换 aliyun 源 |
| 13 | `download.docker.com` 的 gpg 下载被重置 | 网络 | ✅ 换 aliyun 源 |
| 14 | Docker Hub 直连超时，镜像拉不动 | 网络 | ✅ 配加速源 |
| 15 | Docker 把 `FORWARD` 置 DROP，会断 k3s Pod 网络 | 冲突 | ✅ systemd drop-in 修复 |
| 16 | GitHub release 下载超时，kind 装不上 | 网络 | ✅ 改 `go install` |
| 17 | `/usr/local/bin/kind` 残留 700 KB 半截文件，报 `Permission denied` | 收尾 | ✅ 已解决 |
| 18 | `profile.d` 里的 `GOPROXY` 对非登录 shell 不生效 | 配置 | ✅ 改 `go env -w` |
| 19 | 镜像源统一到火山引擎 `mirrors.ivolces.com`，但该站没有 golang / goproxy / dockerhub | 源策略 | ✅ 已切 apt+docker |
| 20 | agent 节点没有 `k3s.service`，重启单元名是 `k3s-agent` | 踩坑 | ✅ 已解决 |
| 21 | k3s 把仓库配置渲染成 `certs.d/<host>/hosts.toml`，`grep config.toml` 查不到 | 排查方式 | ✅ 已澄清 |
| 22 | 改 `insecure-registries` 必须重启 dockerd，重启后又得复查 `FORWARD` | 连锁风险 | ✅ 已验证 |

---

## 1. 私钥权限过宽，ssh 拒绝使用

**现象**

```
Bad permissions. Try removing permissions for user: DESKTOP-7T7R3JP\CodexSandboxUsers ...
@@@@ WARNING: UNPROTECTED PRIVATE KEY FILE! @@@@
Load key "C:\\Users\\24410\\Downloads\\gpu.pem": bad permissions
root@180.184.175.138: Permission denied (publickey,password).
```

**根因**：`C:\Users\24410\Downloads\gpu.pem` 继承了上级目录的 ACE，除本人外还有
`CodexSandboxUsers`、`SYSTEM`、`Administrators` 可读。Windows OpenSSH 认为私钥可能泄露，直接拒绝加载——
注意它**不会**降级成「继续尝试」，而是当成没有这把钥匙，于是表现成「公钥认证失败」，很容易误判成服务器
没配好公钥。

**处理**：复制到临时目录并断开继承，只留当前用户：

```powershell
Copy-Item -LiteralPath "C:\Users\24410\Downloads\gpu.pem" -Destination "$env:TEMP\gpu-deploy-key.pem" -Force
icacls "$env:TEMP\gpu-deploy-key.pem" /inheritance:r /grant:r "$($env:USERNAME):(F)"
```

**结论**：不要改动原始私钥的权限（用户可能还要用别的工具打开它），复制一份收紧即可。
判断要点：`Permission denied (publickey,password)` 前面如果出现 `bad permissions`，问题在**本地**，不在服务器。

---

## 2. 服务器缺 docker / go / git，`make up` 不可用

**现象**：`scripts/up.sh` 第 9 行 `need docker kind kubectl helm go` 会缺依赖退出。
实测服务器只有 `kubectl`、`k3s`、`helm`、`make`、`curl`、`python3`，**没有 docker、go、git**；且这台是
2C/8G 的云主机，就算装了 docker 也没有嵌套虚拟化跑 kind。

**根因**：`up.sh` 的设计目标是「一台干净的 Linux 开发机，从零造一个 kind 演示集群」，
不是「往已有集群里部署控制台」。

**处理**：把编译搬到本机（Windows 有 go 1.27），交叉编译 `linux/amd64` 单二进制上传；
前端已通过 `//go:embed web` 打进去，服务器侧不需要任何运行时依赖（CGO 关闭，静态链接）。

**结论**：部署目标机和生产集群不是同一类机器时，**构建与运行要分开**。这也是为什么新增了
`deploy/server/deploy-to-server.ps1`，它只做「编译 → 上传 → 起服务」，不碰集群。
（后续已在服务器上补齐 docker/go/git/kind，见 #12~#18 与手册 §9；但「交叉编译单二进制」仍是更省事的发布方式。）

---

## 3. 已有 k3s 集群，重跑 `up.sh` 会推倒重来

**现象**：部署前探测到服务器上已经有 `k3s v1.37.3+k3s1`、3 节点、24 张假卡、Volcano 1.12.0、
Kueue v0.21.1、4 个部门队列，还有 16 小时前留下的演示作业。

**根因**：`up.sh` 会 `kind create cluster` 建**新集群**，并把 kubeconfig 覆盖到 `.run/kubeconfig`；
在这台机器上执行等于凭空多一个集群，控制台还会连到空集群，展示全 0 数据。

**处理**：本次只部署控制台本体，集群侧零改动，kubeconfig 直接取 k3s 的 admin 配置。

**结论**：部署前先跑 `kubectl get nodes / get queue / get pods -A` 确认基线，再决定「新建」还是「接入」。
控制台拿到既有真实资源，才是这个项目想要的演示效果。

---

## 4. k3s kubeconfig 指向 `127.0.0.1:6443`

**现象**：`/etc/rancher/k3s/k3s.yaml` 里 `server: https://127.0.0.1:6443`，证书 SAN 也只有回环和节点内网地址。

**处理**：控制台与服务同机部署，直接复用该配置 → 零改造。若要把控制台搬到别的机器，需按
`docs/06` 第 6 节的写法加 `tls-server-name` 并放通 6443。

**结论**：控制台是「单集群、近端」组件，与 apiserver 同机是最省事的形态；跨机部署属于另一套证书方案。

---

## 5. PowerShell 拼接 ssh 命令时 `jsonpath` 被转义破坏

**现象**：本地执行

```
ssh ... "kubectl get deploy -o jsonpath='{range .spec.template.spec.containers[*]}{.image}{\"\n\"}{end}'"
```

PowerShell 先吃掉一层引号，远端拿到的是 `{\ \n\}`，kubectl 报
`unrecognized character in action: U+005C '\'`；python 单行脚本里的 `[]`、`,` 也被 PowerShell
当成表达式解析，直接 `Missing expression after ','`。

**根因**：Windows PowerShell → ssh → 远端 bash 之间存在**两层引号与转义**，`\`、`'`、`{}`、`[]` 都是雷区。

**处理**：所有多行/含特殊字符的远端操作改成「本地写 `.sh` → `scp` 上传 → `ssh bash /tmp/x.sh`」。
一次性排障脚本用完即弃，复杂命令再也不拼字符串。

**结论**：跨 PowerShell 与 bash 传脚本，**传文件而不是拼命令**。这条同样适用于以后写部署脚本。

---

## 6. 控制台先于 apiserver 启动会 Fatal 退出

**现象**：`main.go` 里 `newCluster()` 失败直接 `log.Fatalf`，进程退出。
如果 systemd 在 k3s 还没就绪时拉起控制台，会连续退出重启，日志刷一片 `初始化 k8s 客户端失败`。

**处理**：单元文件加 `After=network-online.target k3s.service` + `Wants=network-online.target`，
并配 `Restart=always`、`RestartSec=3` 兜底。实测 `systemctl restart` 后 4 秒接口回 200。

**结论**：裸进程托管要显式声明启动顺序；`Restart=always` 只是兜底，不能替代 `After=`。

---

## 7. ⚠️ `zoneaware` 自定义插件未加载

**现象**：`/api/overview` 的 `scheduler.version` 是 `docker.io/volcanosh/vc-scheduler:v1.12.0`（官方镜像），
`volcano-scheduler-configmap` 的 tiers 里只有 `priority / gang / conformance / overcommit / drf / predicates /
proportion / nodeorder`，**没有 `zoneaware`**。

**根因**：Volcano 插件是编译期注册（`pkg/scheduler/plugins/factory.go`），必须用
`scheduler-plugin/zoneaware/build.sh` 打出自定义镜像；而这台服务器没有 docker/nerdctl，本地也起不了
kind，构建链路缺环。README §5 已如实说明模块 H 只有设计层面证据。

**待办** → **已于 2026-12-14 11:15 完成**：镜像 `v1.12.0-zoneaware2` 已推到内网仓库并上线，插件加载、
权重 70/30 解析正确（当时在 kind 集群上 az1/az2 偏好作业分别落 `k3s-server`/`work02`，执行中新踩了 #24~#27 四个坑）。

**2026-12-16 在三节点真集群复核**（`gpu-node-01/02=az1·rdma`、`gpu-node-03=az2·tcp`）：
`scheduler-plugin/zoneaware/test-h.sh` 四用例全过 —— 软偏好 az2 → `gpu-node-03`；偏好 `az9`（不存在的区）
照样调度成功（证明 `AddNodeOrderFn` 只打分、不过滤）；偏好 rdma → 落 rdma 节点；`nodeSelector` 硬约束 az2 → `gpu-node-03`。
日志每例一行 `zoneaware: task <ns>/<pod> placed on node <node>`（`zoneaware.go:109`）。

**结论**：控制台侧已能展示 `topology.zone` 打分所需的所有标签，插件补上即可闭环。
（现已闭环，见本条待办说明。）

---

## 8. ⚠️ 集群遗留脏数据污染控制台视图

**现象**：`gpu-pool/kueue-infer-4p` 状态 `Failed`，4 个 Pod `Unknown`（16 小时前节点重启导致）；
`kueue-overquota` 长期 `Suspended`（等 Kueue 准入 16 卡）。控制台因此出现
`pod group is not ready ... 4 Failed` 的 warn 事件，`totals.queuedJobs=1`。

**说明**：这恰恰证明控制台读的是真实数据——不是 bug（`reason.go` 也给这两类打了正确的 `suspend` /
`NotEnoughResources` 归因）。本次部署未清理集群资源，属于用户资产。

**待办**（需要时执行）：

```bash
kubectl -n gpu-pool delete job kueue-infer-4p --cascade=foreground
kubectl -n gpu-pool delete pods --field-selector status.phase=Unknown
```

---

## 9. ⚠️ 高危：无鉴权的写接口暴露在公网

**现象**：`-addr 0.0.0.0:8080`，`http://180.184.175.138:8080/api/...` 从外网可直接调用，而且这些接口带写操作
（`POST /api/queues`、`/api/queues/{name}/capability`、`/api/jobs/{ns}/{name}/priority|evict`），
后端用的是 k3s **admin** kubeconfig，权限等于 `cluster-admin`。

**风险**：任何知道 IP 的人都能建队列、改配额、驱逐别人的训练作业，甚至借控制台间接操作集群。

**处理**（短期已确认可用的最小成本方案，按力度递增）：

1. 云安全组把 8080 入方向限制到自己的出口 IP；
2. 控制台只监听 `127.0.0.1`，用 `ssh -L 8080:127.0.0.1:8080 root@180.184.175.138` 隧道访问；
3. 前置 nginx + Basic Auth（`auth_basic` + htpasswd），控制台改听 `127.0.0.1:18080`。

**结论**：演示阶段可以接受「安全组限 IP」，但**不能长期裸奔**；若要做成面试可分享的链接，优先走 3。

---

## 10. ⚠️ 日志不轮转

`StandardOutput=append:/var/log/gpu-console.log` 持续追加，无上限。快照周期 2s，正常量很小，
但出现反复重连时会持续刷错误行。建议加 `/etc/logrotate.d/gpu-console`（配置见
`08-cloud-deploy-guide.md` §6.3）。

---

## 11. 公网端口放通确认

**现象**：服务器内 `ufw` 为 `inactive`，`iptables` 只有 k3s 自己的链，没有本地拒绝规则，
但从本机访问 `http://180.184.175.138:8080/api/overview` 直接 200。

**结论**：说明云侧安全组已经放通 8080，不需要在系统内再开防火墙。换端口时记得**安全组与 `-addr` 一起改**，
只改一边会出现「本机 200、公网超时」的假故障。

---

## 工具链补齐阶段（2026-12-14 09:35 ~ 09:50）

这一阶段的目标是把 `make up` 依赖的 docker / go / git / kind 装上。整体结论：**apt 与镜像加速是关键路径**，
凡是走 `go.dev` / `download.docker.com` / `github.com/releases` 的下载都失败了，全部换国内镜像或 `go install` 绕过。

---

## 12. `go.dev` 不可达，Go 官方压缩包下不下来

**现象**

```
curl: (28) Operation timed out after 10001 milliseconds with 0 bytes received
go.dev=000
```

**根因**：该机器（火山引擎）出口对 `go.dev` 不通；`download.docker.com` 首页能返回 200，但 `go.dev` 连 TCP 都超时。

**处理**：探测了 5 个源，只有 aliyun 可用（其余 403/404）：

```
302  https://golang.google.cn/dl/go1.23.4.linux-amd64.tar.gz
200  https://mirrors.aliyun.com/golang/go1.23.4.linux-amd64.tar.gz   ← 用它
403  https://mirrors.ustc.edu.cn/golang/...
404  https://mirrors.tuna.tsinghua.edu.cn/golang/...（版本路径变了）
404  https://mirrors.huaweicloud.com/go/...
```

解压到 `/usr/local/go` 后软链到 `/usr/local/bin/go`，保证非交互 shell 也能 `go`。

**结论**：版本按项目 `go.mod` 的 `go 1.23` 选 1.23.4，**不要图新装 1.25+**——`k8s.io/client-go v0.31.3`
这套依赖对 1.23 是稳的，升大版本容易碰上 vet/依赖行为变化。

---

## 13. `download.docker.com` 的 gpg 下载被对端重置

**现象**：apt 源首页 200，但取 key 时

```
curl: (35) OpenSSL SSL_connect: Connection reset by peer in connection to download.docker.com:443
```

**处理**：当时改用 aliyun 的 docker-ce 镜像源（gpg 和 packages 同源），装到 `docker-ce 29.10.2`。
后续（#19）已统一换成火山引擎 `https://mirrors.ivolces.com/docker/linux/ubuntu`，gpg 同样取自该站。

**结论**：`xx.sohu/aliyun/tuna` 这类镜像源要**连 gpg key 一起换**，只换 packages 地址会在 `apt update` 报
`NO_PUBKEY`。

---

## 14. Docker Hub 直连超时，镜像拉不动

**现象**：`docker run busybox` 卡住，`curl https://registry-1.docker.io/v2/` → 000（443 连接超时）。

**处理**：探测加速源后写入 `/etc/docker/daemon.json`：

```
docker.1panel.live        200
docker.m.daocloud.io      401（正常，需 token）
dockerproxy.net           200
docker.1ms.run            401
hub.rat.dev               302
mirror.ccs.tencentyun.com 000（只对腾讯云 VPC 内可用）
```

配 `registry-mirrors` 三个源后 `docker pull busybox:1.36` 秒过，`docker run` 正常。

**结论**：`docker info` 里要能看到 `RegistryConfig.Mirrors` 才算生效；`401` 不代表源坏，它只是要求 token。

---

## 15. Docker 把 `FORWARD` 改成 DROP，会断掉 k3s 的 Pod 网络（本次最有价值的一条）

**现象**：装完 docker 后 `iptables -S FORWARD` 首行为 `-P FORWARD DROP`。此时 k3s 的 Pod 跨节点通信
和出网会静默失败——**节点还是 Ready，Pod 也不重启，很容易被误判成「网络抖了一下」**。

**根因**：docker-ce 启动时会把自己的转发链插到 FORWARD 并重置默认策略为 DROP，与 k3s 依赖的
FORWARD ACCEPT 冲突。这是 k3s + docker 同机部署的经典坑。

**处理**：加 systemd drop-in，在 docker 每次启动后把策略改回来：

```ini
# /etc/systemd/system/docker.service.d/10-fix-forward.conf
[Service]
ExecStartPost=/sbin/iptables -P FORWARD ACCEPT
```

**验证**：`iptables -S FORWARD | head -1` → `-P FORWARD ACCEPT`；重启 docker 后复查仍是 ACCEPT；
`kubectl get nodes` 3/3 Ready，控制台 200。**注意 `iptables -P` 不持久化**，所以必须靠 drop-in 而不是手敲。

---

## 16. GitHub release 下载超时，kind 装不上

**现象**：`https://github.com/.../kind-linux-amd64` 下载 59 秒只拿到 715 KB / 11 MB 就超时；
`ghfast.top`、`gh-proxy.com`、`ghproxy.net` 三个加速前缀也都失败。

**处理**：既然 Go 工具链和 `goproxy.cn` 已经通了，直接源码装：

```bash
go install sigs.k8s.io/kind@v0.31.0          # 17 秒装完
install -m755 "$(go env GOPATH)/bin/kind" /usr/local/bin/kind
kind version                                  # kind v0.31.0 go1.23.4 linux/amd64
```

**结论**：**有 Go 就能绕开绝大多数 GitHub release 的墙**，`go install` 是这机器上装 CLI 的最稳路径。

---

## 17. 残留半截 `kind` 文件导致 `Permission denied`

**现象**：重跑安装脚本时报

```
/usr/local/bin/kind: Permission denied
```

**根因**：上一轮 curl 下载被超时打断，留下了 715 KB 的**残缺文件**（没有执行位），
脚本里 `command -v kind` 判定「已安装」于是跳过下载，实际执行时才炸。

**处理**：`rm -f /usr/local/bin/kind` 后重装。**教训**：下载类脚本要么写临时文件再 `mv`（原子替换），
要么在 curl 失败时确保 `rm` 掉半截文件——本次原来的 `rm` 放在循环末尾，最后一次失败仍会残留。

---

## 18. `profile.d` 里的 `GOPROXY` 对非登录 shell 不生效

**现象**：写了 `/etc/profile.d/go.sh`（`export GOPROXY=https://goproxy.cn,direct`），但
`ssh host 'go env GOPROXY'` 仍显示官方默认 `https://proxy.golang.org,direct`；而在服务器上编译项目时
因为 `proxy.golang.org` 不可达，`go build` 会卡在下载依赖。

**根因**：`ssh host 'cmd'`、`systemd`、cron 都是**非登录 shell**，不读 `/etc/profile.d/*`。

**处理**：改用 Go 自己的持久化配置，写在 `/root/.config/go/env`，与 shell 类型无关：

```bash
go env -w GOPROXY=https://goproxy.cn,direct GOSUMDB=off
```

验证：`ssh host 'go env GOPROXY'` → `https://goproxy.cn,direct`；随后 `go build` 56 秒编译本项目成功。

**结论**：机器级的 Go 代理配置只认 `go env -w`，`profile.d` 只能管交互式登录。

---

## 19. 镜像源统一到火山引擎：能切的和不能切的

**背景**：这台机器本来就在火山引擎上，apt 的 ubuntu 源已经是 `http://mirrors.ivolces.com/ubuntu/`，
但 docker-ce 当时为了绕开 `download.docker.com` 的 gpg 重置，临时用了 aliyun。要求统一到
`https://mirrors.ivolces.com`。

**做了什么**：先把站点全部目录探了一遍，才发现这个镜像站**不是全量镜像**，只能切一部分：

```
✅ /ubuntu/                      200（jammy、jammy-security、jammy-updates、jammy-backports 齐全）
✅ /docker/linux/ubuntu/         200（jammy stable 有 115 个 docker-ce 版本，gpg 同站可取）
✅ /kubernetes/apt、/yum         200（但只有 kubernetes-xenial 旧 dist，已冻结）
✅ /pypi/ /alpine/ /centos/ /debian/ /jenkins/
❌ /golang/ /go/ /goproxy/       404 —— 没有 Go 仓库
❌ /docker/v2/                   404 —— 不是 Registry v2 终点，做不了 pull-through 加速
```

**最终源策略**：

| 用途 | 源 | 原因 |
|---|---|---|
| Ubuntu apt | `https://mirrors.ivolces.com/ubuntu` | 站内，且从 http 升到 https |
| docker-ce | `https://mirrors.ivolces.com/docker/linux/ubuntu` | 站内有完整仓库，gpg 同站 |
| Go 安装包 | `https://mirrors.aliyun.com/golang` | ivolces 无 golang |
| Go 模块 | `https://goproxy.cn,direct` | ivolces 无 goproxy |
| Docker Hub | `docker.1panel.live` 等 3 个社区加速 | ivolces 无 v2 端点 |

**操作**：`sed` 把 ubuntu 源协议换成 https（suite 不动），重写 `docker.list` + 重取 gpg，`apt-get update`。
源文件都留了 `.bak-20261214-104455` 备份。

**验证**：`apt-cache policy docker-ce` 显示候选来自 `mirrors.ivolces.com/docker/linux/ubuntu`；
5 个 docker 包与 git 包全部解析到 ivolces；docker active、`FORWARD` 仍 ACCEPT、k3s 3/3 Ready、控制台 200。

**结论**：换镜像源前**先列目录站**，不要假设「国内镜像 == 全量镜像」。判断一个 URL 能不能当
`registry-mirrors` 的标准是它能否响应 `/v2/`，别拿「首页 200」当依据。

---

## 私有镜像仓库阶段（2026-12-14 11:00 ~ 11:25）

---

## 20. agent 节点没有 `k3s.service`，重启报 `Unit k3s.service not found`

**现象**：批量重启三节点时，`k3s-server` 正常，两个 worker 都报

```
Failed to restart k3s.service: Unit k3s.service not found.
```

**根因**：k3s 的 server 与 agent 是**两个不同的 systemd 单元**——control-plane 节点是 `k3s.service`，
worker 节点是 `k3s-agent.service`。脚本里写死 `k3s` 就只对 server 有效。

**处理**：脚本改成先探测单元名再重启：

```bash
u=$(systemctl list-unit-files | grep -oE "^k3s-agent?\.service" | head -1)
systemctl restart "${u%.service}"
```

**影响**：因为这次重启没生效，worker 的 containerd 仍是旧配置，`certs.d` 里看不到新仓库 ——
后续「Pod 拉不到内网镜像」的假象就是这么来的。**改完 registries.yaml 一定要确认单元真的重启了。**

---

## 21. k3s 不再把仓库配置写进 `config.toml`，而是 `certs.d/<host>/hosts.toml`

**现象**：按老经验 `grep 172.31.11.166:5000 /var/lib/rancher/k3s/agent/etc/containerd/config.toml`
得到 0 条匹配，一度以为配置没生效。

**根因**：k3s v1.31+（containerd 2.x）改用 `config_path` 机制，主配置里只有：

```toml
[plugins.'io.containerd.cri.v1.images'.registry]
  config_path = "/var/lib/rancher/k3s/agent/etc/containerd/certs.d"
```

真正的仓库配置是被渲染成**每个 host 一个目录**：

```
/var/lib/rancher/k3s/agent/etc/containerd/certs.d/172.31.11.166:5000/hosts.toml
```

**正确查法**：

```bash
ls /var/lib/rancher/k3s/agent/etc/containerd/certs.d
cat /var/lib/rancher/k3s/agent/etc/containerd/certs.d/172.31.11.166:5000/hosts.toml
```

**结论**：验证「仓库配置是否生效」看 `certs.d` 目录，不要看 `config.toml`。

---

## 22. 生成的 `hosts.toml` 主地址是 https，http 只是 fallback

**现象**：`hosts.toml` 长这样（脚本只配了 http endpoint）：

```toml
server = "https://172.31.11.166:5000/v2"
[host."http://172.31.11.166:5000/v2"]
  capabilities = ["pull", "resolve"]
```

**含义**：containerd 先试 https（仓库没开 TLS，必然失败）再回落 http。所以 **pull 没问题**（实测 12ms
拉到），但 **push 会走 https 然后失败**，日志里还会带一条 TLS 握手错误噪音。

**处理**：约定「**推送统一走本机 docker**（`127.0.0.1:5000`，daemon 已配 `insecure-registries`），
集群侧只负责 pull」。若真需要 containerd push，得给仓库加 TLS 或用 `k3s ctr images push --plain-http`。

---

## 23. 改 `insecure-registries` 要重启 dockerd，重启后必须复查 `FORWARD`

**现象**：`/etc/docker/daemon.json` 加 `insecure-registries` 后必须 `systemctl restart docker` 才生效；
而 docker 重启会重新设置 iptables，第 15 条那个 `FORWARD DROP` 的坑就有机会复现。

**处理**：`registry-setup.sh` 里在 `systemctl restart docker` 之后**立即**打印
`iptables -S FORWARD | head -1` 作为断言，本次输出仍是 `-P FORWARD ACCEPT`（drop-in 生效）。

**结论**：**任何** docker 重启操作后面都跟一条 FORWARD 检查，这是这台机器上最容易静默出事的点。

---

## 24. `git clone` 拿 Volcano 源码跑到 240s 超时；改用 goproxy 的模块 zip

**现象**：`git clone --depth 1 --branch v1.12.0 https://github.com/volcano-sh/volcano` 一直不动，
超时被杀；`github.com` release 下载慢是同源问题（见 #15）。

**处理**：走 Go 模块代理拿源码包，17 MB 秒下：

```bash
curl -o volcano.zip https://goproxy.cn/volcano.sh/volcano/@v/v1.12.0.zip
```

**附带坑**：模块 zip 的根前缀是 `volcano.sh/volcano@v1.12.0/`，不是 `volcano@v1.12.0/`。
第一版脚本按 `names[0].split('/')[0]` 截断，解出来是 `volcano-v1.12.0/volcano.sh/volcano@v1.12.0/...`
多套两层，`go build` 直接报 `go.mod not found`。改成按 `@v1.12.0/` 定位前缀后，1186 个文件正常落地。

**结论**：拿 Go 项目源码，goproxy 的 `@v/<ver>.zip` 比 clone 稳得多；解包时先 `print(z.namelist()[0])`
看一眼前缀，别猜。

---

## 25. 跳过 clone 的判断造出空 `.git`，`go build` 报 VCS status 128

**现象**：`build.sh` 用 `[ ! -d "$SRC/.git" ]` 决定要不要 clone，为了跳过慢 clone 手工 `mkdir .git`，
`go build` 报：

```
error obtaining VCS status: exit status 128
Use -buildvcs=false to disable VCS stamping.
```

**处理**：`GOFLAGS="-buildvcs=false -mod=mod" go build ./cmd/scheduler`。

**结论**：源码树里存在残缺的 `.git`（空目录或非仓库）会触发这个错，编译容器化项目时统一带
`-buildvcs=false` 最省事。脚本里已固化到 `build.sh`。

---

## 26. 真 bug：`Arguments.GetFloat64` 不认字符串，权重被静默丢弃

**现象**：configmap 写 `zoneaware.zoneWeight: "60"`，插件启动日志却是默认值，另有一行
`Could not parse argument: 60 for key zoneaware.zoneWeight to float64`。

**根因**：`framework.Arguments` 是 `map[string]interface{}`，`GetFloat64` 只处理 `float64`/`int`；
configmap 里的 `"60"` 是**字符串**，解析失败后**静默回退默认值**——权重怎么改都没反应，
看起来像"插件没生效"。

**处理**：在 `zoneaware.go` 里加 `argFloat()`，兼容 `float64`/`int`/`string`（`strconv.ParseFloat`），
`New()` 改用它；日志级别提到 `Warningf`，无法解析时不再无声。

**验证**：把权重设成非默认的 `70/30`，日志出现 `zoneaware: session open, zoneWeight=70.0 networkWeight=30.0`。

**结论**：改插件参数一定要打日志回显实际生效值，**用非默认值验证**，否则"改了没效果"查不出是解析丢了还是逻辑没跑。

---

## 27. ⚠️ 最容易误判的一条：k3s 重启后假 GPU 设备插件不重新注册，节点 GPU 变 0

**现象**：`zoneaware` 上线后建的两个 vcjob 4 个 Pod 全 `Pending`，`NODE` 空，
调度器日志也没有任何放置记录，第一反应是"插件把调度搞坏了"。

**真因**：`kubectl get nodes` 显示三节点 `nvidia.com/gpu` 的 capacity/allocatable **都是 0**。
假 GPU 插件（`kube-system/fake-gpu-plugin`）是常驻进程，**kubelet 重启后不会重新注册设备**，
进程还 `Running`、DaemonSet 也 3/3 Ready，但新的 kubelet 里没有这些设备，
于是所有请求 GPU 的新 Pod 都无法调度（已在跑的 Pod 不受影响，所以集群"看起来正常"）。
本次触发点是 §10 配 `registries.yaml` 时重启过 k3s 和 k3s-agent。

**处理**：

```bash
kubectl -n kube-system rollout restart ds/fake-gpu-plugin
kubectl -n kube-system rollout status ds/fake-gpu-plugin --timeout=120s
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" alloc="}{.status.allocatable.nvidia\.com/gpu}{"\n"}{end}'
# k3s-server alloc=8  work01 alloc=8  work02 alloc=8
```

**结论**：**每次重启 k3s/kubelet 之后，必须复查节点 `nvidia.com/gpu` 是否为 8**，
这是判断"集群 GPU 资源是否还在"的最快指标。设备插件 DaemonSet Ready ≠ 设备已注册。
排障顺序也要固定：先看资源是否存在，再看调度器逻辑。

---

## 28. vcjob 二次 `kubectl apply` 被 webhook 拒绝

**现象**：复用同名 vcjob 改 annotation 时：

```
admission webhook "validatejob.volcano.sh" denied the request:
job updates may not change fields other than `minAvailable`, `tasks[*].replicas under spec` and `PriorityClassName`
```

**处理**：`kubectl -n gpu-pool delete job h-pin-az1 h-pin-az2` 后重建。

**结论**：Volcano Job 的可变字段被严格限制，测试脚本要先 delete 再 create，不要靠 apply 覆盖。
另外 `minAvailable: 1` 时单个 Pod 能先跑起来，便于观察落点；设成 replicas 数量会变成 gang，
一个卡不够就整组 Pending，反而不利于验证。

---

## 29. ⚠️ PodGroup 的 `minResources` 里带 GPU，会被 Volcano 的 proportion 判「队列额度不足」

**现象**：集群空闲 16 张卡、1 卡作业却永远 Pending，PodGroup 事件只有一句
`Normal Unschedulable volcano queue resource quota insufficient`，条件里写
`1/1 tasks in gang unschedulable: pod group is not ready, 1 Pending, 1 minAvailable; Pending: 1 Unschedulable`（`NotEnoughResources`）。
调度器日志里这个作业连 `Try to allocate resource to N tasks of Job` 都没有 —— 它根本没进入 allocate 阶段。
页面侧表现为「Kueue 已准入、Pod 已创建，但就是不落地」，很容易被误读成「节点卡不够」。

**二分定位**（同一批探针，只有 PodGroup 不同）：

| 探针 | PodGroup `minResources` | 结果 |
|---|---|---|
| `iso-a` | 不写 | Running |
| `iso-d` | 只有 `cpu: 100m, memory: 64Mi` | Running |
| `iso-c` | 只有 `nvidia.com/gpu: "1"` | Pending（`queue resource quota insufficient`）|
| `iso-b` | cpu + memory + gpu | Pending |
| `iso-e` | `nvidia.com/gpu: "1000m"` | Pending（与数量写法无关）|

**根因**：`pkg/scheduler/plugins/proportion/proportion.go` 的 `JobEnqueueable`：

```go
if job.PodGroup.Spec.MinResources == nil { return util.Permit }   // 没写 minResources 直接放行
minReq := job.GetMinResources()
r := minReq.Clone().Add(attr.allocated).Add(attr.inqueue).Sub(attr.elastic)
if r.LessEqualWithDimension(attr.realCapability, minReq) { ... } else {
    ssn.RecordPodGroupEvent(..., "queue resource quota insufficient")   // 就是这条事件
    return util.Reject
}
```

`attr.realCapability` 是队列按 `weight` 从集群总量里分到的份额：四个部门队列 `weight` 都是 1，
24 卡 ÷ 4 ≈ 6 卡/队列。`dept-a` 当时已分配 8 卡 —— **已经超过自己的份额**，于是任何带
`nvidia.com/gpu` 的 `minResources` 新作业（1 卡）都会被判 `8 + 1 > 6` 拒绝；而没写 `minResources` 的作业
走上面那个 `return util.Permit` 短路，完全绕过检查，所以能落地。CPU / memory 那一维份额足够大（32 核/4 = 8 核），
所以只写 cpu/memory 的 `iso-d` 也正常。

这跟之前那条「Volcano 报 `resource in cluster is overused` 但实测有空卡」是同一类问题：
**Volcano 侧还有一层自己的额度判断（overcommit / proportion），和 Kueue 的配额打架**。

**影响面**：改前控制台提交的作业都会写 `minResources`（含 `nvidia.com/gpu: minAvailable × gpuPerPod`）。
只要某个队列的已分配量超过它的 weight 份额（dept-a 长期如此），该队列新提交的作业就会卡在这一层，
而 Kueue 侧显示「已准入」，两边说法矛盾。改后此路径消失。

**已采用解法（2026-12-16 落地，方案 1）**：控制台不再往 `minResources` 写 GPU 项，只留 `cpu: 100m` /
`memory: 64Mi` —— gang 语义由 `minMember` 负责，节点级 GPU 由 task requests 保证；配额只由 Kueue 一处决定。

**实测复核**：部署后提交 1 卡 + `networkPreference=rdma` 的作业，PodGroup `spec.minResources` 为
`{"cpu":"100m","memory":"64Mi"}`，10 秒内 `Running` 于 `gpu-node-01`（rdma 节点），PodGroup 无
`queue resource quota insufficient`；此前同样参数会被这条 `proportion` 判据挡死。

另有两个候选方案（当时评估，未采用）：调大四个 Volcano `Queue.weight`（治标，权重本来只用于 sorting）；
把 `proportion` 从 tiers 里摘掉（会同时失去 queue 排序与 `Overused` 判断，副作用更大）。

**结论**：`minResources` 在 Volcano 里不只是「gang 最小资源」，还是 overcommit/proportion 的**入队额度凭证**；
在 Kueue 管配额的前提下，它的 GPU 项等于给配额加了个第二判官。