#!/usr/bin/env bash
# 公共函数：日志、依赖检查、集群封装、等待重试。
# 被 up.sh / down.sh / demo.sh / tdm.sh 共同 source。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER="${CLUSTER:-gpu-pool}"
NS="${NS:-gpu-pool}"
VOLCANO_VERSION="${VOLCANO_VERSION:-v1.12.0}"
VOLCANO_CHART_VERSION="${VOLCANO_CHART_VERSION:-1.12.0}"
KUEUE_VERSION="${KUEUE_VERSION:-v0.21.1}"
CONSOLE_ADDR="${CONSOLE_ADDR:-:8080}"
RUN_DIR="$ROOT/.run"
KUBECONFIG_FILE="$RUN_DIR/${CLUSTER}.kubeconfig"

C_RESET=$'\033[0m'; C_INFO=$'\033[1;36m'; C_OK=$'\033[1;32m'; C_WARN=$'\033[1;33m'; C_ERR=$'\033[1;31m'

log()  { printf '%s==>%s %s\n' "$C_INFO" "$C_RESET" "$*"; }
ok()   { printf '%s  ✓%s %s\n' "$C_OK" "$C_RESET" "$*"; }
warn() { printf '%s  !%s %s\n' "$C_WARN" "$C_RESET" "$*"; }
die()  { printf '%s  ✗%s %s\n' "$C_ERR" "$C_RESET" "$*" >&2; exit 1; }

need() {
  for c in "$@"; do
    command -v "$c" >/dev/null 2>&1 || die "缺少依赖：$c（安装方式见 README 的「前置条件」）"
  done
}

# 封装 kubectl，始终指向本项目的 kind 集群，避免误操作到 ~/.kube/config 里的生产集群
kube() { kubectl --context "kind-$CLUSTER" "$@"; }

# kube_wait <描述> <超时秒> <命令...>：命令返回 0 即视为就绪
kube_wait() {
  local desc="$1" timeout="$2"; shift 2
  local i=0
  printf '   等待 %s ' "$desc"
  until "$@" >/dev/null 2>&1; do
    i=$((i + 2))
    if [ "$i" -ge "$timeout" ]; then
      printf '\n'
      die "等待超时（${timeout}s）：$desc"
    fi
    printf '.'
    sleep 2
  done
  printf ' ok\n'
}

wait_pods_ready() { # wait_pods_ready <namespace> <selector> <超时秒>
  local ns="$1" sel="$2" timeout="${3:-300}"
  kube_wait "Pod 就绪 $ns/$sel" "$timeout" \
    bash -c "kubectl --context kind-$CLUSTER -n $ns wait --for=condition=Ready pod -l '$sel' --timeout=5s"
}

gpu_ready() { # 所有 worker 的 allocatable 都有 8 张卡
  local n
  n=$(kube get nodes -l '!node-role.kubernetes.io/control-plane' \
        -o jsonpath='{range .items[*]}{.status.allocatable.nvidia\.com/gpu}{"\n"}{end}' 2>/dev/null \
        | grep -c '^8$' || true)
  [ "${n:-0}" -ge 3 ]
}

# 打印一段可直接复制的验证命令，方便现场演示时对照真实输出
show_cmd() { printf '%s  $ %s%s\n' "$C_WARN" "$*" "$C_RESET"; }