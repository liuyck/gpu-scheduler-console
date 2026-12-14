#!/usr/bin/env bash
# 把 apt / docker-ce 源统一到火山引擎开源镜像站（https://mirrors.ivolces.com）
# 适用：Ubuntu 22.04（jammy）云主机。幂等，重复执行无副作用。
#
# 用法：bash deploy/server/switch-mirrors.sh
set -euo pipefail
MIRROR=${MIRROR:-https://mirrors.ivolces.com}
TS=$(date +%Y%m%d-%H%M%S)
export DEBIAN_FRONTEND=noninteractive
log() { printf '\n==> %s\n' "$*"; }

log "0 备份源配置（后缀 .bak-$TS）"
cp -a /etc/apt/sources.list "/etc/apt/sources.list.bak-$TS"
[ -f /etc/apt/sources.list.d/docker.list ] && \
  cp -a /etc/apt/sources.list.d/docker.list "/etc/apt/sources.list.d/docker.list.bak-$TS"

log "1 ubuntu 源：统一到 ${MIRROR}/ubuntu（含 https）"
# 覆盖常见上游写法（官方 archive.ubuntu.com / 各种国内镜像），统一指向 ivolces
sed -i -E "s#https?://(archive\.ubuntu\.com|mirrors\.[a-z0-9.-]+|repo\.huaweicloud\.com)/ubuntu#${MIRROR}/ubuntu#g" /etc/apt/sources.list
grep -E '^deb ' /etc/apt/sources.list

log "2 docker-ce 源：${MIRROR}/docker/linux/ubuntu"
install -m0755 -d /etc/apt/keyrings
curl -fsSL --max-time 30 "${MIRROR}/docker/linux/ubuntu/gpg" -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
cat >/etc/apt/sources.list.d/docker.list <<EOF
deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] ${MIRROR}/docker/linux/ubuntu jammy stable
EOF
cat /etc/apt/sources.list.d/docker.list

log "3 刷新索引并确认来源"
apt-get update -qq
for p in docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin; do
  printf '%-26s %s\n' "$p" "$(apt-cache policy "$p" | grep -m1 -oE 'https?://[^ ]+')"
done

log "4 注意事项：ivolces 镜像站没有 golang / goproxy / dockerhub 加速"
echo "  Go 安装包：沿用 https://mirrors.aliyun.com/golang"
echo "  Go 模块  ：go env -w GOPROXY=https://goproxy.cn,direct"
echo "  Docker Hub 拉取：/etc/docker/daemon.json 里的 registry-mirrors 保持不变（ivolces 未提供 v2 pull-through）"