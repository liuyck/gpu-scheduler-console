#!/usr/bin/env bash
# 一键拉起：kind 集群 + 假加速卡 + Volcano(带自定义插件) + Kueue + 控制台
#
# 幂等：重复执行会跳过已存在的集群/镜像，只补齐缺的部分。
# 时间：机器上没缓存镜像时约 6~10 分钟；已缓存时 2 分钟左右。
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

need docker kind kubectl helm go
mkdir -p "$RUN_DIR" "$ROOT/_build"

log "1/9 检查 docker 可用性"
docker info >/dev/null 2>&1 || die "docker daemon 未运行（或当前用户没权限）"
ok "docker ok"

log "2/9 创建 kind 集群 $CLUSTER（3 worker / 每台 8 张假卡）"
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  ok "集群已存在，跳过创建"
else
  kind create cluster --config "$ROOT/deploy/kind/cluster.yaml"
fi
kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG_FILE" >/dev/null
kube_wait "3 个 worker Ready" 180 \
  bash -c "kubectl --context kind-$CLUSTER wait --for=condition=Ready node -l '!node-role.kubernetes.io/control-plane' --timeout=10s"
kube label node -l '!node-role.kubernetes.io/control-plane' \
  node.kubernetes.io/instance-type=gpu-node-8x --overwrite >/dev/null
ok "节点就绪：$(kube get nodes --no-headers | wc -l) 个（含 control-plane）"

log "3/9 构建镜像：假 GPU device plugin"
docker build -q -t gpu-console/fake-gpu:dev "$ROOT/deploy/fake-gpu" >/dev/null
kind load docker-image --name "$CLUSTER" gpu-console/fake-gpu:dev >/dev/null
ok "gpu-console/fake-gpu:dev"

log "4/9 构建镜像：带 zoneaware 插件的 volcano-scheduler（首次会 clone 上游源码并编译，约 2~4 分钟）"
VOLCANO_VERSION="$VOLCANO_VERSION" bash "$ROOT/scheduler-plugin/zoneaware/build.sh"
kind load docker-image --name "$CLUSTER" "gpu-console/volcano-scheduler:$VOLCANO_VERSION-zoneaware" >/dev/null
ok "gpu-console/volcano-scheduler:$VOLCANO_VERSION-zoneaware"

log "5/9 安装 Volcano（helm，然后换成我们自己的 scheduler 镜像）"
helm repo add volcano-sh https://volcano-sh.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update volcano-sh >/dev/null
helm upgrade --install volcano volcano-sh/volcano \
  --namespace volcano-system --create-namespace \
  --version "$VOLCANO_CHART_VERSION" \
  --set basic.image_pull_policy=IfNotPresent \
  --wait --timeout 6m
kube -n volcano-system set image deploy/volcano-scheduler '*=gpu-console/volcano-scheduler:'"$VOLCANO_VERSION"'-zoneaware' >/dev/null
kube apply -f "$ROOT/deploy/volcano/scheduler-configmap.yaml" >/dev/null
kube -n volcano-system rollout restart deploy/volcano-scheduler >/dev/null
kube -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s >/dev/null
kube -n volcano-system logs deploy/volcano-scheduler --tail=20 2>/dev/null | grep -q "zoneaware" \
  && ok "自定义插件已被调度器加载（日志出现 zoneaware）" \
  || warn "日志里暂时没抓到 zoneaware 字样，稍后可复查：kubectl -n volcano-system logs deploy/volcano-scheduler | grep zoneaware"

log "6/9 安装假 GPU device plugin 并等节点上报 8 张卡"
# 清单里的镜像地址是云上 registry（172.31.11.166:5000）用的；kind 里换成刚 load 进去的本地镜像。
kube apply -f "$ROOT/deploy/fake-gpu/rbac.yaml" >/dev/null
kube apply -f "$ROOT/deploy/fake-gpu/daemonset.yaml" >/dev/null
kube -n kube-system set image ds/fake-gpu-plugin fake-gpu=gpu-console/fake-gpu:dev >/dev/null
kube -n kube-system patch ds fake-gpu-plugin --type=merge \
  -p '{"spec":{"template":{"spec":{"containers":[{"name":"fake-gpu","imagePullPolicy":"IfNotPresent"}]}}}}' >/dev/null
kube -n kube-system rollout status ds/fake-gpu-plugin --timeout=180s >/dev/null
kube_wait "3 台 worker 上报 nvidia.com/gpu=8" 240 gpu_ready
ok "集群总卡数：$(kube get nodes -o jsonpath='{range .items[*]}{.status.allocatable.nvidia\.com/gpu}{"+"}{end}' 2>/dev/null | tr -d '+')"

log "7/9 安装 Kueue $KUEUE_VERSION（准入层）"
kubectl apply --server-side -f "https://github.com/kubernetes-sigs/kueue/releases/download/$KUEUE_VERSION/manifests.yaml" >/dev/null
kube -n kueue-system rollout status deploy/kueue-controller-manager --timeout=240s >/dev/null
kube create namespace "$NS" --dry-run=client -o yaml | kube apply -f - >/dev/null
kube apply -f "$ROOT/deploy/kueue/10-resource-flavor-and-cq.yaml" >/dev/null
kube apply -f "$ROOT/deploy/kueue/20-local-queue.yaml" >/dev/null
ok "Kueue 就绪"

log "8/9 创建队列与优先级"
kube apply -f "$ROOT/deploy/volcano/priorityclasses.yaml" >/dev/null
kube apply -f "$ROOT/deploy/queues.yaml" >/dev/null
ok "dept-a/b/c/d 已创建（capability 8/4/6/4）"

log "9/9 编译并启动控制台"
(cd "$ROOT/backend" && CGO_ENABLED=0 go build -trimpath -o "$ROOT/_build/console" .)
if [ -f "$RUN_DIR/console.pid" ] && kill -0 "$(cat "$RUN_DIR/console.pid")" 2>/dev/null; then
  kill "$(cat "$RUN_DIR/console.pid")" || true
  sleep 1
fi
nohup "$ROOT/_build/console" -kubeconfig "$KUBECONFIG_FILE" -addr "$CONSOLE_ADDR" \
  >"$RUN_DIR/console.log" 2>&1 &
echo $! >"$RUN_DIR/console.pid"
kube_wait "控制台 API 就绪" 60 \
  bash -c "curl -sf http://127.0.0.1${CONSOLE_ADDR}/api/overview >/dev/null"
ok "控制台已启动：http://127.0.0.1${CONSOLE_ADDR}/ （日志：.run/console.log）"

cat <<EOF

$(printf '%s环境就绪%s' "$C_OK" "$C_RESET")

  控制台      http://127.0.0.1${CONSOLE_ADDR}/
  kubeconfig  $KUBECONFIG_FILE
  下一步      bash scripts/demo.sh all      # 按 A~J 顺序跑完整个演示
              bash scripts/demo.sh reset    # 清空演示负载
              bash scripts/down.sh          # 销毁集群
EOF