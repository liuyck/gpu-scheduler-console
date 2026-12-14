#!/usr/bin/env bash
# 服务器侧一键体检：控制台 / 私有仓库 / k3s / GPU 设备 / 自定义调度器
# 用法：bash deploy/server/health-check.sh
set -uo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}

echo "=== 1 主机与内核"
. /etc/os-release; echo "$PRETTY_NAME  $(uname -r)  cpu=$(nproc) mem=$(free -g | awk '/Mem:/{print $2}')G disk=$(df -h / | awk 'NR==2{print $4}')free"

echo
echo "=== 2 关键服务"
for s in k3s docker gpu-console; do printf '%-12s %s\n' "$s" "$(systemctl is-active $s)"; done
docker ps --filter name=registry --format 'registry     {{.Status}}'

echo
echo "=== 3 端口"
for p in 8080 5000; do ss -lntp 2>/dev/null | awk -v p=":$p" '$4 ~ p {print p" -> "$6}' | head -1; done

echo
echo "=== 4 节点与 GPU 设备（重启 k3s 后必查，0 表示设备插件没注册）"
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"  ready="}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}{"  gpu="}{.status.allocatable.nvidia\.com/gpu}{"  zone="}{.metadata.labels.topology\.zone}{"  net="}{.metadata.labels.network\.class}{"\n"}{end}'

echo
echo "=== 5 调度器与插件"
kubectl -n volcano-system get deploy volcano-scheduler \
  -o jsonpath='image: {.spec.template.spec.containers[0].image}{"\n"}{range .status.conditions[*]}{.type}={.status}{"\n"}{end}'
kubectl -n volcano-system get cm volcano-scheduler-configmap -o jsonpath='{.data.volcano-scheduler\.conf}' | grep -n zoneaware || echo "!! configmap 里没有 zoneaware"

echo
echo "=== 6 控制台接口"
curl -s http://127.0.0.1:8080/api/overview | python3 -c 'import sys,json;d=json.load(sys.stdin);t=d.get("totals",{});print("totals:",t);print("scheduler:",d.get("scheduler"))' 2>/dev/null || echo "!! /api/overview 不可用"

echo
echo "=== 7 私有仓库"
curl -s -o /dev/null -w "v2: %{http_code}\n" http://127.0.0.1:5000/v2/
curl -s http://127.0.0.1:5000/v2/_catalog?n=100; echo