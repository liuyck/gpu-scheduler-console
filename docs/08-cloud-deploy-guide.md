# 08 云服务器部署指导手册（控制台 → 180.184.175.138）

本手册记录把 `gpu-scheduler-console` 后端控制台部署到一台**已有 k3s 集群的公网服务器**上的完整过程，
按「环境 → 方案取舍 → 步骤 → 验证 → 运维 → 排障」组织，命令可直接复制执行。
过程里踩的坑单独记在 [`09-deploy-issues.md`](09-deploy-issues.md)。

---

## 1. 当前部署结果（2026-12-14 实测）

| 项目 | 值 |
|---|---|
| 访问入口 | `http://180.184.175.138:8080/` |
| 健康探针 | `GET /api/overview` → 200 |
| 二进制 | `/opt/gpu-console/bin/console`（linux/amd64，前端已 embed，63 MB） |
| kubeconfig | `/etc/gpu-console/kubeconfig`（600，源自 k3s admin 配置） |
| systemd | `gpu-console.service`，`enabled` + `Restart=always` |
| 日志 | `/var/log/gpu-console.log`（append，不切割，见 §6.3） |
| 部署脚本 | `deploy/server/deploy-to-server.ps1`（Windows 侧幂等部署） |
| 单元文件 | `deploy/server/gpu-console.service` |

首次启动后抓到的真实快照（证明数字来自集群而不是假数据）：

```
totals    : {"gpu":24,"used":0,"free":24,"nodes":3,"cardsPerNode":8,
             "utilization":0,"queuedJobs":1,"queuedGpu":16,"borrowed":0,"lendable":11}
scheduler : {"name":"volcano","version":"docker.io/volcanosh/vc-scheduler:v1.12.0",
             "pods":["volcano-scheduler-78877db545-2mqcc(ready=true)"],"healthy":true}
queues    : dept-a capability=8 guarantee=4 / dept-b 4·2 / dept-c 6·3 / dept-d 4·2
```

---

## 2. 目标服务器现状（部署前的实测基线）

| 项 | 值 |
|---|---|
| 主机名 / OS | `k3s-server` / Ubuntu 22.04.4 LTS，x86_64 |
| 规格 | 2 vCPU / 8 GB / 系统盘 49 GB（已用 4.7 GB） |
| 编排 | k3s `v1.37.3+k3s1`，1 server + 2 agent（`work01`、`work02`），containerd 2.3.7 |
| 加速卡 | 每节点 8 张假 `nvidia.com/gpu`，集群共 24 张（`fake-gpu-plugin` DaemonSet 3/3） |
| 调度器 | Volcano `v1.12.0`，`kubectl apply` 官方 install 清单装的（不是 helm release） |
| 准入层 | Kueue `v0.21.1`，helm release `kueue` |
| 队列 | `default` + `dept-a/b/c/d`（capability 8/4/6/4） |
| 已有工具 | kubectl、helm、make、curl、python3 |
| 当时缺的工具 | docker、go、git、kind（决定了首次部署只能走「交叉编译 + 二进制」方案，见 §3） |
| 现已补齐（09:50） | git 2.34.1、go 1.23.4、docker 29.10.2 + buildx 0.39.1 + compose 5.8.1、kind 0.31.0，详见 §9 |

---

## 3. 方案取舍：为什么不用 `make up`

项目自带的 `scripts/up.sh` 走的是「docker + kind 现场造集群」的路子，在这台机器上三个条件全不满足：

1. 机器上没有 docker，也没有虚拟化权限去跑 kind 的嵌套容器；
2. `up.sh` 第一行就 `need docker kind kubectl helm go`，缺一个直接退出；
3. 更关键的是**这台机器上已经有可用集群**（24 张卡、Volcano、Kueue 都在跑）。重跑 `up.sh` 会再造一个 kind 集群，等于把已有资源推倒。

所以本次采用**只部署控制台本体**的方案，集群侧一行不动：

```
本机(Windows)  go build GOOS=linux  →  单二进制（前端 embed）
        │ scp
        ▼
服务器 /opt/gpu-console/bin/console  +  /etc/gpu-console/kubeconfig
        │
        └─ systemd 托管，-addr 0.0.0.0:8080，每 2s 抓一次 apiserver 快照
```

选这个方案的直接好处：控制台和集群生命周期解耦，重启服务不影响作业；升级只替换一个文件；
集群侧任何组件（Volcano/Kueue/队列）都是既有的真实资源，控制台看到的都是真数据。

---

## 4. 部署步骤（可复现）

### 4.1 修私钥权限（Windows 侧必做）

Windows OpenSSH 会校验私钥 ACL，权限过宽直接拒绝加载，报 `bad permissions`。
把私钥复制一份并只保留当前用户权限：

```powershell
$dst = "$env:TEMP\gpu-deploy-key.pem"
Copy-Item -LiteralPath "C:\Users\24410\Downloads\gpu.pem" -Destination $dst -Force
icacls $dst /inheritance:r /grant:r "$($env:USERNAME):(F)"
```

### 4.2 交叉编译 Linux 版后端

```powershell
cd backend
$env:CGO_ENABLED="0"; $env:GOOS="linux"; $env:GOARCH="amd64"
go build -trimpath -o ..\_build\console-linux .
```

`main.go` 里 `//go:embed web` 把 `web/index.html` 打进了二进制，所以**只需要传一个文件**，
不用管静态资源目录。

### 4.3 上传并准备目录

```bash
ssh -i key.pem root@180.184.175.138 "mkdir -p /opt/gpu-console/bin /etc/gpu-console"
scp -i key.pem _build/console-linux root@180.184.175.138:/opt/gpu-console/bin/console
ssh -i key.pem root@180.184.175.138 "chmod +x /opt/gpu-console/bin/console"
```

### 4.4 准备 kubeconfig

k3s 的 admin 配置在 `/etc/rancher/k3s/k3s.yaml`，`server:` 指向 `https://127.0.0.1:6443`，
所以**必须把控制台跑在这台服务器上**（或改用 `tls-server-name` 指向公网地址，见 `docs/06` 第 6 节）。

```bash
cp /etc/rancher/k3s/k3s.yaml /etc/gpu-console/kubeconfig
chmod 600 /etc/gpu-console/kubeconfig
```

### 4.5 安装 systemd 单元

```bash
scp deploy/server/gpu-console.service root@180.184.175.138:/etc/systemd/system/
ssh -i key.pem root@180.184.175.138 "
  systemctl daemon-reload &&
  systemctl enable --now gpu-console &&
  systemctl status gpu-console --no-pager"
```

单元关键内容（完整文件见 `deploy/server/gpu-console.service`）：

```ini
[Service]
ExecStart=/opt/gpu-console/bin/console -addr 0.0.0.0:8080 -kubeconfig /etc/gpu-console/kubeconfig -interval 2s
Restart=always
RestartSec=3
StandardOutput=append:/var/log/gpu-console.log
StandardError=append:/var/log/gpu-console.log
```

`After=k3s.service`：保证开机时先有 apiserver 再起控制台，避免启动即 `Fatal` 退出后反复重启。

### 4.6 一键重放

上面 4.2~4.5 已经固化成脚本，改一行参数就能重跑（幂等，重复执行等于覆盖二进制 + 重启）：

```powershell
pwsh -File deploy/server/deploy-to-server.ps1 -Server 180.184.175.138 -Key C:\Users\24410\Downloads\gpu.pem
```

### 4.7 放通端口

服务器本机 `ufw` 是 `inactive`，`iptables` 只有 k3s 自己的链，没有本地拦截；
公网能直接访问说明**云侧安全组已放通 8080**。换端口时只改 `-addr` 参数并同步安全组，不要两边只改一边。

---

## 5. 验证清单

逐条执行，全部通过才算部署成功：

```bash
# 1 服务状态
systemctl is-active gpu-console            # active
systemctl is-enabled gpu-console           # enabled（开机自启）

# 2 本机接口
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/api/overview   # 200

# 3 关键数据是否来自真实集群
curl -s http://127.0.0.1:8080/api/overview | python3 -c "
import json,sys; d=json.load(sys.stdin)
print(d['totals']); print(d['scheduler'])"

# 4 页面可加载（前端是 embed 的静态文件）
curl -s http://127.0.0.1:8080/ | head -5
```

实测输出对照：

| 检查项 | 期望 | 实测 |
|---|---|---|
| `totals.gpu` / `nodes` | 24 / 3 | 24 / 3 ✅ |
| `totals.cardsPerNode` | 8 | 8 ✅ |
| `queues` 数量与配额 | 4 个部门队列 8/4/6/4 | 一致 ✅ |
| `scheduler.healthy` | true | true ✅ |
| 公网访问（从本地 Windows） | 200 | 200 ✅ |
| 重启后自恢复 | 重启 4s 后 200 | 通过 ✅ |

浏览器打开 <http://180.184.175.138:8080/> 即为控制台首页，数据每 2 秒刷新。

---

## 6. 日常运维

### 6.1 常用命令

```bash
systemctl status gpu-console --no-pager     # 状态
systemctl restart gpu-console               # 重启
journalctl -u gpu-console -n 100 --no-pager # 启动日志（stdout 已重定向到文件，这里一般只有 systemd 记录）
tail -f /var/log/gpu-console.log            # 应用日志
ss -lntp | grep 8080                        # 端口占用排查
```

### 6.2 发布新版本（滚动替换二进制）

```powershell
# 本地重新编译后
scp -i key.pem _build/console-linux root@180.184.175.138:/opt/gpu-console/bin/console.new
ssh -i key.pem root@180.184.175.138 "
  install -m755 /opt/gpu-console/bin/console.new /opt/gpu-console/bin/console &&
  systemctl restart gpu-console"
```

先传 `.new` 再 `install`，避免「传一半时服务正好重启」导致的半个二进制。

### 6.3 日志不切割的风险

`StandardOutput=append:` 不会轮转，长期跑会把 `/var/log/gpu-console.log` 撑大（当前每 2 秒一次快照，
量不大，但报错刷屏时会涨）。线上建议加一条 `/etc/logrotate.d/gpu-console`：

```
/var/log/gpu-console.log {
    daily
    rotate 7
    compress
    missingok
    notifempty
    copytruncate
}
```

### 6.4 回滚与下线

```bash
# 回滚到部署前的 kubeconfig（若有备份）
cp /etc/gpu-console/kubeconfig.bak /etc/gpu-console/kubeconfig

# 停止控制台（不影响集群里任何作业）
systemctl disable --now gpu-console

# 彻底清理
systemctl disable --now gpu-console && rm -rf /opt/gpu-console /etc/gpu-console \
  /etc/systemd/system/gpu-console.service /var/log/gpu-console.log && systemctl daemon-reload
```

---

## 7. 排障表

| 现象 | 原因 | 处理 |
|---|---|---|
| `ssh` 报 `Bad permissions` / `UNPROTECTED PRIVATE KEY FILE` | Windows 私钥 ACL 含其他用户 | 见 §4.1，`icacls` 收紧权限 |
| `Permission denied (publickey)` 且未提示权限问题 | 用户名/端口不对，或公钥未注入 | 试 `ubuntu@`，`-p` 指定端口，`ssh -v` 看握手 |
| 服务 `Active: activating` 反复重启 | kubeconfig 不可读 / 指向不可达的 apiserver | `systemctl status` 看 `log.Fatalf` 信息；确认 `/etc/gpu-console/kubeconfig` 是 600 且 `server:` 为 `127.0.0.1:6443` |
| 页面打开空白、接口 503 | 快照还没抓成功（apiserver 连不上） | `tail /var/log/gpu-console.log`；`kubectl get nodes` 是否正常 |
| 页面能开但数字全 0 | kubeconfig 权限不足，读不到 nodes/queues | 换 k3s admin 配置；或检查是否被 RBAC 限制 |
| 公网打不开、本机 200 | 云安全组未放通 8080 | 控制台加安全组入方向规则（建议只放自己的出口 IP） |
| `bind: address already in use` | 8080 被占 | `ss -lntp \| grep 8080`，改 `-addr :18080` 或杀掉占用进程 |
| 想装到 k8s 里当 Pod 跑 | 需要 in-cluster 配置 + 镜像仓库 | 本机没 docker，需要先在别处 `docker build` 再推 registry；见 §8 |

---

## 8. 已知缺口（如实说明，不要当成已完成的成果）

1. **模块 H（`zoneaware` 自定义插件）在当前服务器上仍未生效**：`volcano-scheduler` 还跑官方镜像
   `docker.io/volcanosh/vc-scheduler:v1.12.0`，`volcano-scheduler-configmap` 里也没有 `zoneaware` 条目。
   阻碍已经从「没有构建工具」变成「只差执行」——§9 已把 docker/buildx 装好，现在可以直接
   `bash scheduler-plugin/zoneaware/build.sh` 出镜像，再 `docker save | k3s ctr images import -`
   导进 k3s containerd。控制台的 `/api/nodes` 已经能展示 `topology.zone` 标签，插件补上即可看到打分差异。
2. **集群里有两处遗留脏数据**，会在控制台里显示成告警/失败：`gpu-pool/kueue-infer-4p` 为 `Failed`、
   它的 4 个 Pod 处于 `Unknown`（节点重启后的孤儿 Pod），`kueue-overquota` 长期 `Suspended` 等配额。
   本次部署没有清理集群资源，需要时用 `kubectl -n gpu-pool delete job kueue-infer-4p --cascade=foreground` 收尾。
3. **控制台没有任何鉴权**，而它带写接口（建队列、改配额、置顶、驱逐），现在挂在公网 `:8080` 上，
   等于把集群的调度控制面暴露出去。短期措施：安全组只放自己的 IP；中期措施：前置 nginx + Basic Auth
   或只监听 `127.0.0.1` 再用 SSH 隧道访问。**不要长期裸奔。**
4. 控制台以 `systemd` 裸进程方式运行，未容器化；放进 k8s 需要镜像仓库和 in-cluster RBAC，
   属于后续工作，不在本次范围。

---

## 9. 工具链补齐（2026-12-14 09:35 ~ 09:50）

首次部署时服务器只有 kubectl / helm / make / curl / python3，`make up` 的 `need docker kind kubectl helm go`
直接退出。现已按下面的顺序补齐，**全部验证过，且没有影响既有 k3s 集群**。

### 9.1 最终版本清单

| 工具 | 版本 | 安装方式 | 路径 |
|---|---|---|---|
| git | 2.34.1 | `apt install git` | `/usr/bin/git` |
| go | 1.23.4 | aliyun 镜像 tar 包解压 | `/usr/local/go/bin/go`（软链 `/usr/local/bin/go`） |
| docker | 29.10.2 | aliyun docker-ce apt 源 | `/usr/bin/docker` |
| buildx | 0.39.1 | `docker-buildx-plugin` | docker 插件 |
| compose | 5.8.1 | `docker-compose-plugin` | docker 插件 |
| kind | 0.31.0 | `go install sigs.k8s.io/kind@v0.31.0` | `/usr/local/bin/kind` |

`kubectl v1.37.3+k3s1`、`helm v3.22.2`、`make 4.3` 是机器自带的，没动。

### 9.2 安装要点（每一条都对应一次踩坑，见 `09-deploy-issues.md` #12~#17）

```bash
# 1) git
apt-get update && apt-get install -y git

# 2) go：go.dev 不可达（10s 超时），走 aliyun 镜像
curl -fsSL -o /tmp/go.tgz https://mirrors.aliyun.com/golang/go1.23.4.linux-amd64.tar.gz
rm -rf /usr/local/go && tar -C /usr/local -xzf /tmp/go.tgz
ln -sf /usr/local/go/bin/go /usr/local/bin/go
# 关键：代理必须写进 go env，profile.d 对非登录 shell 不生效
go env -w GOPROXY=https://goproxy.cn,direct GOSUMDB=off

# 3) docker：官方源 gpg 下载被重置，换 aliyun 镜像源
curl -fsSL https://mirrors.aliyun.com/docker-ce/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] \
  https://mirrors.aliyun.com/docker-ce/linux/ubuntu jammy stable" > /etc/apt/sources.list.d/docker.list
apt-get update && apt-get install -y docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin

# 4) Docker Hub 直连超时，配加速源
cat >/etc/docker/daemon.json <<'EOF'
{
  "registry-mirrors": [
    "https://docker.1panel.live",
    "https://docker.m.daocloud.io",
    "https://dockerproxy.net"
  ],
  "log-driver": "json-file",
  "log-opts": { "max-size": "50m", "max-file": "3" }
}
EOF
systemctl restart docker

# 5) kind：GitHub release 下载超时、ghfast/gh-proxy 也不稳，改用 go install 绕开
go install sigs.k8s.io/kind@v0.31.0
install -m755 "$(go env GOPATH)/bin/kind" /usr/local/bin/kind
```

### 9.3 必须做的一步：修 `FORWARD` 策略

Docker 启动时会把 iptables `FORWARD` 默认策略改成 `DROP`，k3s 的 Pod 跨节点和出网转发会立刻断。
已加 systemd drop-in，每次 docker 启动后自动改回：

```ini
# /etc/systemd/system/docker.service.d/10-fix-forward.conf
[Service]
ExecStartPost=/sbin/iptables -P FORWARD ACCEPT
```

验证：`iptables -S FORWARD | head -1` → `-P FORWARD ACCEPT`；
装完后 `kubectl get nodes` 三节点仍 `Ready`、控制台 `/api/overview` 仍 200。

### 9.4 验证记录（实测）

| 验证项 | 命令 | 结果 |
|---|---|---|
| go 能编出本项目后端 | 上传 `backend/` 后 `go build -trimpath -o console-test .` | 56s 编译成功，产物 59 MB ✅ |
| go 模块代理 | `go env GOPROXY` | `https://goproxy.cn,direct` ✅ |
| docker 守护进程 | `docker info --format '{{.ServerVersion}} {{.Driver}}'` | `29.10.2 overlay2` ✅ |
| 镜像拉取 | `docker pull busybox:1.36` | 走加速源拉取成功 ✅ |
| buildkit 构建 | `docker build` 一个 `FROM busybox` 的最小镜像 | `docker run` 输出 `build-ok` ✅ |
| 集群健康 | `kubectl get nodes` | 3/3 Ready ✅ |
| 控制台 | `curl 127.0.0.1:8080/api/overview` | 200 ✅ |
| 资源余量 | `free -m` / `df -h` | 内存可用 6.0 GB，磁盘可用 41 GB ✅ |

### 9.5 现在 `make up` 能跑了吗？

依赖齐了，但**不建议在这台机器上跑**：`up.sh` 会 `kind create cluster` 造一个 1+3 节点的嵌套集群，
4 个 kind 容器在 2C/8G 上和 k3s 抢 CPU/内存，而且控制台还会被重新指向新集群的 kubeconfig。
工具链的价值在另外两处：

- **在服务器上直接编译后端**（`go build`，已实测 56s），不用再走 Windows 交叉编译；
- **构建 `zoneaware` 自定义调度器镜像**（`build.sh` + `docker save | k3s ctr images import -`），
  补上模块 H 的唯一缺环。