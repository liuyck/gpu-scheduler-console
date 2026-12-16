#!/usr/bin/env bash
# 模块 H 验证：自定义 Volcano 插件 zoneaware 的 nodeOrderFn 打分是否真的生效
#
# 当前集群拓扑（3 节点 / 24 卡）：
#   gpu-node-01  az1 · rdma
#   gpu-node-02  az1 · rdma
#   gpu-node-03  az2 · tcp
#
# 插件规则（scheduler-plugin/zoneaware/zoneaware.go）：
#   zone 命中 +100（线上 zoneWeight=100）/ network 命中 +100（networkWeight=100）/ 无偏好给中性 50
#   它是**纯打分**：AddNodeOrderFn 不过滤节点，偏好不命中只是拿 0 分，不会把 Pod 卡住。
#
# 用例：
#   A 偏好 az2        → 期望落 gpu-node-03（唯一的 az2 节点）
#   B 偏好 az9（不存在）→ 期望照样调度成功 = 证明插件不过滤，只打分
#   C 偏好 rdma       → 期望落在 rdma 节点（-01 或 -02），不落 tcp 的 -03
#   D 硬约束 az2      → nodeSelector 只在 -03 落地，用来对比「软偏好 vs 硬约束」
#
# 用法：bash test-h.sh          （跑完自动清理）
#       KEEP=1 bash test-h.sh   （保留 Pod 方便手动看）
set -uo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/gpu-console/kubeconfig}
REG=${REG:-172.31.11.166:5000}
NS=${NS:-gpu-pool}
IMG=${IMG:-${REG}/gpu-console/smoke:v1}
SLEEP_SEC=${SLEEP_SEC:-240}

say() { echo; echo "=== $*"; }

gen() { # gen <name> <zone-pref> <net-pref> <zone-hard>
  local name=$1 zp=$2 np=$3 zh=$4
  cat <<EOF
---
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata:
  name: ${name}
  namespace: ${NS}
spec:
  minMember: 1
  queue: dept-a
---
apiVersion: v1
kind: Pod
metadata:
  name: ${name}
  namespace: ${NS}
  annotations:
    scheduling.k8s.io/group-name: ${name}
$( [ -n "$zp" ] && echo "    scheduler.zoneaware.volcano.sh/preferred-zone: \"${zp}\"" )
$( [ -n "$np" ] && echo "    scheduler.zoneaware.volcano.sh/preferred-network: \"${np}\"" )
spec:
  schedulerName: volcano
  restartPolicy: Never
$( [ -n "$zh" ] && printf '  nodeSelector:\n    topology.zone: "%s"\n' "$zh" )
  containers:
    - name: c
      image: ${IMG}
      command: ["sh", "-c", "sleep ${SLEEP_SEC}"]
      resources:
        limits:
          nvidia.com/gpu: 1
EOF
}

say "0 前置：节点标签与空闲卡（插件打分的依据）"
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"  zone="}{.metadata.labels.topology\.zone}{"  net="}{.metadata.labels.network\.class}{"  alloc="}{.status.allocatable.nvidia\.com/gpu}{"  revocable="}{.metadata.labels.volcano\.sh/revocable-zone}{"\n"}{end}'
echo

say "1 插件的权重参数是否被解析（configmap 里的字符串最容易被静默丢弃）"
kubectl -n volcano-system get cm volcano-scheduler-configmap -o jsonpath='{.data.volcano-scheduler\.conf}' | grep -A3 -i zoneaware || echo "(configmap 里没找到 zoneaware 段)"
echo "-- 运行中的 scheduler 镜像："
kubectl -n volcano-system get deploy volcano-scheduler -o jsonpath='{.spec.template.spec.containers[0].image}'
echo

say "2 下发四个用例"
{ gen h-soft-az2 az2 "" ""; gen h-soft-az9 az9 "" ""; gen h-soft-rdma "" rdma ""; gen h-hard-az2 "" "" az2; } \
  | kubectl apply -f -
START=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "起始时刻 $START"

say "3 等 25 秒看落点"
sleep 25
for p in h-soft-az2 h-soft-az9 h-soft-rdma h-hard-az2; do
  ph=$(kubectl -n "$NS" get pod "$p" -o jsonpath='{.status.phase}' 2>/dev/null)
  n=$(kubectl -n "$NS" get pod "$p" -o jsonpath='{.spec.nodeName}' 2>/dev/null)
  z=$(kubectl get node "${n:-none}" -o jsonpath='{.metadata.labels.topology\.zone}' 2>/dev/null)
  net=$(kubectl get node "${n:-none}" -o jsonpath='{.metadata.labels.network\.class}' 2>/dev/null)
  echo "$p  phase=${ph:-?}  node=${n:-未调度}  zone=${z:-?}  net=${net:-?}"
done

say "4 判据（对照期望）"
fail=0
chk() { # chk <pod> <期望节点表达式> <期望说明>
  local p=$1 want=$2 desc=$3 n
  n=$(kubectl -n "$NS" get pod "$p" -o jsonpath='{.spec.nodeName}' 2>/dev/null)
  if [ -z "$n" ]; then echo "✗ $p 未调度 —— $desc"; fail=1; return; fi
  case "$n" in
    $want) echo "✓ $p → $n（$desc）" ;;
    *)     echo "✗ $p → $n（期望 $want：$desc）"; fail=1 ;;
  esac
}
chk h-soft-az2  gpu-node-03 "偏好 az2，应命中唯一的 az2 节点"
chk h-soft-az9  gpu-node-0* "偏好 az9 根本不存在，仍应调度成功（插件只打分不过滤）"
chk h-soft-rdma gpu-node-0* "偏好 rdma"
chk h-hard-az2  gpu-node-03 "nodeSelector 硬约束 az2"
# rdma 用例单独校验网络面
n=$(kubectl -n "$NS" get pod h-soft-rdma -o jsonpath='{.spec.nodeName}' 2>/dev/null)
if [ -n "$n" ]; then
  net=$(kubectl get node "$n" -o jsonpath='{.metadata.labels.network\.class}')
  [ "$net" = "rdma" ] && echo "✓ h-soft-rdma 落在 rdma 节点（net=$net）" || { echo "✗ h-soft-rdma 落在 net=$net 的节点"; fail=1; }
fi

say "5 调度器日志里的打分痕迹（zoneaware.go:109，AllocateFunc 打点）"
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=4000 2>/dev/null \
  | grep "zoneaware: task" | grep -E "h-soft|h-hard" || echo "(没有 zoneaware 放置日志——插件没被调用，先查 configmap 里 tiers 是否加载了 zoneaware)"

say "6 结果"
if [ "$fail" = "0" ]; then echo "全部通过：软偏好命中、无过滤、硬约束生效三层都成立"; else echo "有用例不符合期望，见上面 ✗"; fi

if [ "${KEEP:-0}" = "1" ]; then
  echo "KEEP=1，保留 Pod：kubectl -n $NS delete pod h-soft-az2 h-soft-az9 h-soft-rdma h-hard-az2"
else
  say "7 清理探针"
  kubectl -n "$NS" delete pod h-soft-az2 h-soft-az9 h-soft-rdma h-hard-az2 --wait=false 2>/dev/null
  kubectl -n "$NS" delete podgroup h-soft-az2 h-soft-az9 h-soft-rdma h-hard-az2 --wait=false 2>/dev/null
fi
exit $fail