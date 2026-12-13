#!/usr/bin/env bash
# 销毁演示环境：停控制台 → 删 kind 集群。构建缓存（.build/_build）保留，方便下次秒起。
#
# 加 KEEP_IMAGES=1 时只删集群不删 docker 镜像缓存（默认就保留镜像缓存）。
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

if [ -f "$RUN_DIR/console.pid" ]; then
  pid="$(cat "$RUN_DIR/console.pid")"
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" && ok "已停止控制台 (pid=$pid)"
  fi
  rm -f "$RUN_DIR/console.pid"
fi

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  kind delete cluster --name "$CLUSTER"
  ok "已删除 kind 集群 $CLUSTER"
else
  warn "集群 $CLUSTER 不存在，跳过"
fi

log "完成。构建缓存保留在 .build/ 与 _build/，下次 up.sh 会直接复用。"