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

**待办**（构建工具已在 #12~#18 补齐，剩下是执行）：跑 `scheduler-plugin/zoneaware/build.sh` 出镜像 →
`docker save gpu-console/volcano-scheduler:v1.12.0-zoneaware | k3s ctr images import -` →
`kubectl -n volcano-system set image deploy/volcano-scheduler ...` → 在 `volcano-scheduler-configmap` 的
tiers 里加 `- name: zoneaware` → 重启并确认日志出现 `zoneaware`。

**结论**：控制台侧已能展示 `topology.zone` 打分所需的所有标签，插件补上即可闭环，但**现在不能说 H 已验证**。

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

**处理**：改用 aliyun 的 docker-ce 镜像源（gpg 和 packages 都从 `mirrors.aliyun.com/docker-ce/linux/ubuntu` 取），
`deb [arch=amd64 signed-by=...] ... jammy stable`，装到 `docker-ce 29.10.2`。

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