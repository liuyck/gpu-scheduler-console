#!/usr/bin/env bash
# 在目标 Linux 服务器上补齐项目依赖的工具链：git / go / docker(+buildx,+compose) / kind
# 适用于：Ubuntu 22.04，直连 go.dev / download.docker.com / github releases 不通的网络环境。
# 源策略：apt 与 docker-ce 走火山引擎开源镜像站（ivolces），Go 走 aliyun（ivolces 无 golang 仓库）。
# 幂等：已安装的会跳过；不改动 k3s 集群本身。
#
# 用法（在目标机上以 root 执行）：
#   bash deploy/server/install-toolchain.sh
set -euo pipefail

GO_VER=${GO_VER:-1.23.4}          # 不要低于项目 go.mod 的 go 1.23
KIND_VER=${KIND_VER:-v0.31.0}
MIRROR=${MIRROR:-https://mirrors.ivolces.com}
GO_MIRROR=${GO_MIRROR:-https://mirrors.aliyun.com/golang}   # ivolces 没有 golang 仓库
DOCKER_MIRROR=${DOCKER_MIRROR:-${MIRROR}/docker/linux/ubuntu}

log() { printf '\n==> %s\n' "$*"; }
export DEBIAN_FRONTEND=noninteractive

log "1/6 基础包：git / curl / ca-certificates / gnupg"
apt-get update -qq
apt-get install -y -qq ca-certificates curl gnupg git >/dev/null
git --version

log "2/6 Go ${GO_VER}（go.dev 不可达；ivolces 没有 golang 仓库，走 aliyun）"
if /usr/local/go/bin/go version >/dev/null 2>&1; then
  echo "已安装：$(/usr/local/go/bin/go version)"
else
  curl -fsSL -o /tmp/go.tgz "${GO_MIRROR}/go${GO_VER}.linux-amd64.tar.gz"
  rm -rf /usr/local/go
  tar -C /usr/local -xzf /tmp/go.tgz
  rm -f /tmp/go.tgz
fi
ln -sf /usr/local/go/bin/go /usr/local/bin/go
ln -sf /usr/local/go/bin/gofmt /usr/local/bin/gofmt
# 关键：代理写进 go env（profile.d 对非登录 shell 不生效）
/usr/local/go/bin/go env -w GOPROXY=https://goproxy.cn,direct GOSUMDB=off
/usr/local/go/bin/go version
/usr/local/go/bin/go env GOPROXY

log "3/6 Docker（走火山引擎镜像站 ${DOCKER_MIRROR}）"
install -m0755 -d /etc/apt/keyrings
if [ ! -s /etc/apt/keyrings/docker.asc ]; then
  curl -fsSL --max-time 30 "${DOCKER_MIRROR}/gpg" -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
fi
cat >/etc/apt/sources.list.d/docker.list <<EOF
deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] ${DOCKER_MIRROR} jammy stable
EOF
apt-get update -qq
apt-get install -y -qq docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin >/dev/null
systemctl enable --now docker >/dev/null 2>&1

log "4/6 Docker Hub 加速（直连 registry-1.docker.io 超时；ivolces 未提供 v2 pull-through）"
mkdir -p /etc/docker
python3 - <<'PY'
import json, os
p = '/etc/docker/daemon.json'
cur = {}
if os.path.exists(p) and os.path.getsize(p) > 0:
    try: cur = json.load(open(p)) or {}
    except Exception: cur = {}
cur['registry-mirrors'] = [
    "https://docker.1panel.live",
    "https://docker.m.daocloud.io",
    "https://dockerproxy.net",
]
cur.setdefault('log-driver', 'json-file')
cur.setdefault('log-opts', {'max-size': '50m', 'max-file': '3'})
json.dump(cur, open(p, 'w'), indent=2, ensure_ascii=False)
PY

log "5/6 修复 FORWARD 策略（Docker 会置 DROP，断 k3s Pod 转发）"
mkdir -p /etc/systemd/system/docker.service.d
cat >/etc/systemd/system/docker.service.d/10-fix-forward.conf <<'EOF'
[Service]
ExecStartPost=/sbin/iptables -P FORWARD ACCEPT
EOF
systemctl daemon-reload
systemctl restart docker
sleep 3
iptables -S FORWARD | head -1

log "6/6 kind（GitHub release 超时，用 go install 绕过）"
if command -v kind >/dev/null 2>&1; then
  kind version
else
  /usr/local/go/bin/go install "sigs.k8s.io/kind@${KIND_VER}"
  install -m755 "$(/usr/local/go/bin/go env GOPATH)/bin/kind" /usr/local/bin/kind
  kind version
fi

log "冒烟测试"
docker pull -q busybox:1.36 >/dev/null && docker run --rm busybox:1.36 echo "docker run ok"
printf 'FROM busybox:1.36\nRUN echo build-ok > /ok\nCMD ["cat","/ok"]\n' > /tmp/Dockerfile.smoke
docker build -q -f /tmp/Dockerfile.smoke -t smoke:test /tmp >/dev/null && docker run --rm smoke:test
docker rmi -f smoke:test >/dev/null 2>&1 || true
rm -f /tmp/Dockerfile.smoke

log "完成"
git --version; go version; docker --version; docker compose version | head -1; kind version
echo
echo "提示：本机已存在 k3s 集群，不要在这台机器上跑 make up（会再造一个 kind 集群抢资源）。"