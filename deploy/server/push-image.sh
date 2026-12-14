#!/usr/bin/env bash
# 把本机构建好的镜像推进内网仓库，并打印可直接写进 YAML 的镜像地址
#
# 用法：
#   deploy/server/push-image.sh <本地镜像:tag> <仓库内名字>[:tag]
# 例：
#   deploy/server/push-image.sh gpu-console/volcano-scheduler:v1.12.0-zoneaware gpu-console/volcano-scheduler:v1.12.0-zoneaware
#   → 172.31.11.166:5000/gpu-console/volcano-scheduler:v1.12.0-zoneaware
#
# 说明：仓库无鉴权，docker 侧已配 insecure-registries，无需 login。
set -euo pipefail
REG=${REG:-172.31.11.166:5000}

SRC=${1:?用法: push-image.sh <本地镜像:tag> <仓库内名字[:tag]>}
DST=${2:-$SRC}
case "$DST" in *:*) ;; *) DST="$DST:latest" ;; esac

TARGET="$REG/$DST"
docker tag "$SRC" "$TARGET"
docker push "$TARGET"

echo
echo "已推送: $TARGET"
echo "K8s 里直接用这个地址："
echo "  image: $TARGET"
echo
echo "当前仓库内容："
curl -s "http://$REG/v2/_catalog?n=100" ; echo
REPO=${DST%:*}
curl -s "http://$REG/v2/$REPO/tags/list" ; echo