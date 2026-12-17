#!/usr/bin/env bash
# 模块 I：TDM（Time Division Multiplexing，分时复用）演示。
#
# 核心事实（来自 volcano/pkg/scheduler/plugins/tdm）：
#   - 节点侧：label volcano.sh/revocable-zone=<zone> 表示这台机器处于「分时借出」状态
#   - 时间窗：scheduler 参数 tdm.revocable-zone.<zone>: "HH:MM-HH:MM"
#     窗口内 = 该 zone 借给 K8s，窗口外 = 归还给专属业务
#   - 任务侧：annotation volcano.sh/preemptable: "true" 才允许上这类节点，
#     并且窗口关闭时会被 TDM 的 victimsFn 分批驱逐（tdm.evict.period 节流）
#
# 用法：
#   bash scripts/tdm.sh on       # 按当前时刻挑一个 zone，打标签 + 起可撤销训练作业
#   bash scripts/tdm.sh close    # 把该 zone 的窗口临时改掉并重启调度器，观察驱逐
#   bash scripts/tdm.sh off      # 还原配置、摘掉标签、删作业
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

CONF="$RUN_DIR/scheduler.conf"

apply_conf() { # apply_conf <train-pool window> <infer-pool window>
  local train_win="$1" infer_win="$2"
  mkdir -p "$RUN_DIR"
  cat >"$CONF" <<EOF
actions: "enqueue, allocate, backfill, preempt, reclaim, shuffle"
tiers:
  - plugins:
      - name: priority
      - name: gang
      - name: conformance
  - plugins:
      - name: overcommit
        arguments:
          overcommit-factor: "1.0"
      - name: drf
      - name: predicates
      - name: proportion
      - name: zoneaware
        arguments:
          zoneaware.zoneWeight: "100"
          zoneaware.networkWeight: "100"
      - name: nodeorder
      - name: tdm
        arguments:
          tdm.revocable-zone.gpu-train-pool: "$train_win"
          tdm.revocable-zone.gpu-infer-pool: "$infer_win"
          tdm.evict.period: "1m"
EOF
  kube -n volcano-system create configmap volcano-scheduler-configmap \
    --from-file=volcano-scheduler.conf="$CONF" --dry-run=client -o yaml | kube apply -f - >/dev/null
  kube -n volcano-system rollout restart deploy/volcano-scheduler >/dev/null
  kube -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s >/dev/null
}

pick_target() { # 按当前钟点选一个「此刻在窗口内」的 zone
  local h; h=$(date +%H); h=$((10#$h))
  if [ "$h" -ge 8 ] && [ "$h" -lt 20 ]; then
    TARGET_ZONE="gpu-train-pool"; NODE_ZONE="az2"; TARGET_WIN="08:00-20:00"
  else
    TARGET_ZONE="gpu-infer-pool"; NODE_ZONE="az1"; TARGET_WIN="20:00-08:00"
  fi
  TARGET_NODE="$(kube get nodes -l "topology.zone=$NODE_ZONE" -o jsonpath='{.items[0].metadata.name}')"
}

case "${1:-on}" in
on)
  pick_target
  log "当前 $(date +%H:%M)，$TARGET_ZONE 窗口 $TARGET_WIN 内 → 借出节点 $TARGET_NODE（zone=$NODE_ZONE）"
  kube label node "$TARGET_NODE" \
    volcano.sh/revocable-zone="$TARGET_ZONE" volcano.sh/revocable-node=true --overwrite >/dev/null
  ok "节点已打上 revocable 标签（这一步等价于「窗口打开」）"
  kube -n "$NS" delete vcjob tdm-night-train --ignore-not-found >/dev/null 2>&1 || true
  kube apply -f "$ROOT/deploy/tdm/10-preemptable-job.yaml" >/dev/null
  kube_wait "4 个可撤销训练 Pod 在 $TARGET_NODE 上跑起来" 180 \
    bash -c "kubectl --context kind-$CLUSTER -n $NS get pods -l volcano.sh/job-name=tdm-night-train -o wide --no-headers | grep -c 'Running' | grep -qv '^0$'"
  show_cmd "kubectl -n gpu-pool get pods -l volcano.sh/job-name=tdm-night-train -o wide"
  kube -n "$NS" get pods -l volcano.sh/job-name=tdm-night-train -o wide
  cat <<'EOF'

  观察点：
    - 4 个 Pod 全部落在被打标签的那台机器上（其余节点正常业务不受影响）
    - 没有 preemptable 标注的普通作业此时反而上不去这台机器（TDM predicate 拒绝），
      可以现场验证：kubectl -n gpu-pool scale ... 或提交 09-fill-22 观察 Pending
EOF
  ;;
close)
  pick_target
  log "模拟「窗口关闭」：把 $TARGET_ZONE 的窗口改成 00:00-00:01（几秒后即过期），重启调度器"
  if [ "$TARGET_ZONE" = "gpu-train-pool" ]; then
    apply_conf "00:00-00:01" "20:00-08:00"
  else
    apply_conf "08:00-20:00" "00:00-00:01"
  fi
  ok "调度器已重启，TDM 认为 $TARGET_ZONE 已过期"
  log "等待 TDM 驱逐可撤销任务（tdm.evict.period=1m，最多约 2 分钟）"
  sleep 75
  show_cmd "kubectl -n gpu-pool get pods -l volcano.sh/job-name=tdm-night-train"
  kube -n "$NS" get pods -l volcano.sh/job-name=tdm-night-train -o wide || true
  show_cmd "kubectl -n gpu-pool get vcjob tdm-night-train -o jsonpath='{.status.state.phase}'"
  kube -n "$NS" get vcjob tdm-night-train -o jsonpath='{.status.state.phase}'; echo
  cat <<'EOF'

  解读（这就是「切换时运行实例如何处理」）：
    1. 驱逐是按 job budget 分批做的（默认每轮每 job 最多 1 个 Pod），不是一刀切 kill 整个作业；
    2. 被驱逐的 Pod 由 VolcanoJob controller 重建 → 重新 enqueue → 因为窗口已关闭，
       它在新一轮里拿不到原节点，只能等下一个窗口，或者落到非 revocable 节点（如果有空卡）；
    3. 业务侧看到的是「作业进度暂停 + 自动续跑」，而不是数据损坏的中断；
    4. 非 preemptable 的普通作业从来不会被放到 revocable 节点上，所以窗口关闭不会误伤线上业务。
       这正是「用 preemptable 标注把可中断工作负载和线上业务隔离」的意义。
EOF
  ;;
off)
  pick_target
  log "还原：恢复标准窗口、摘掉 revocable 标签、删除演示作业"
  apply_conf "08:00-20:00" "20:00-08:00"
  for z in az1 az2; do
    for n in $(kube get nodes -l "topology.zone=$z" -o jsonpath='{.items[*].metadata.name}'); do
      kube label node "$n" volcano.sh/revocable-zone- volcano.sh/revocable-node- >/dev/null 2>&1 || true
    done
  done
  kube -n "$NS" delete vcjob tdm-night-train --ignore-not-found >/dev/null 2>&1 || true
  ok "已还原"
  ;;
*)
  die "用法：bash scripts/tdm.sh {on|close|off}"
  ;;
esac