#!/usr/bin/env bash
# TDM（分时复用 / 潮汐调度）真集群演示脚本 —— 每一步都能停下来讲，不依赖时间窗巧合。
#
# 与 test-tdm.sh 的区别：test-tdm.sh 是「一次性跑完的自测」，这个脚本是「讲解节奏」：
#   setup   备份调度器配置 + 装 tdm 插件 + 补 shuffle action + 给 az2 节点打 revocable 标签
#   land    提交一个 4 卡可撤销训练作业，看它落在「借来的」节点上
#   plain   提交一个不带 preemptable 的对照作业，验证普通作业上不了借用机
#   close   把窗口改成已过期，观察 TDM 分批驱逐 + 作业回到等待
#   reopen  把窗口改回打开，观察 Pod 自动回来
#   restore 还原：原配置、摘标签、删演示作业
#
# 用法：bash demo-tdm-real.sh setup|land|plain|close|reopen|restore|status
# 依赖：kubectl 能直连集群（服务器上 root 直接可用）
set -uo pipefail
NS=gpu-pool
NODE_REVOCABLE_ZONE="az2-borrow"          # 借出方视角的 zone 名（= 推理机房）
TARGET_NODE_LABEL="topology.zone=az2"
WORK=/root/tdm-demo
CONF_CM=volcano-scheduler-configmap
ORIG="$WORK/scheduler.conf.orig"
JOB=tdm-demo-train
PLAIN=tdm-demo-plain
EVICT_PERIOD=20s                          # 演示用节流（生产建议 1m）

mkdir -p "$WORK"

conf_file() { echo "$WORK/scheduler.conf"; }

write_conf() { # write_conf <zone-window>
  local win="$1"
  cat >"$(conf_file)" <<EOF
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
          tdm.revocable-zone.$NODE_REVOCABLE_ZONE: "$win"
          tdm.evict.period: "$EVICT_PERIOD"
EOF
  kubectl -n volcano-system create configmap $CONF_CM \
    --from-file=volcano-scheduler.conf="$(conf_file)" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n volcano-system rollout restart deploy/volcano-scheduler >/dev/null
  kubectl -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s >/dev/null
}

apply_job() { # apply_job <job-name> <with-annotation>
  local name="$1" ann="$2"
  if [ "$ann" = "yes" ]; then
    local pre='volcano.sh/preemptable: "true"'
  else
    local pre='volcano.sh/placeholder: "1"'
  fi
  cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: $name
  namespace: $NS
  annotations:
    ${pre}
spec:
  minAvailable: 2
  maxRetry: 3
  schedulerName: volcano
  priorityClassName: gpu-normal
  queue: dept-b
  policies:
    - event: PodEvicted
      action: RestartJob
  tasks:
    - name: worker
      replicas: 2
      template:
        metadata:
          annotations:
            ${pre}
        spec:
          schedulerName: volcano
          restartPolicy: Never
          nodeSelector:
            topology.zone: az2
          containers:
            - name: worker
              image: busybox:1.36
              command: ["sh", "-c", "echo tdm-pod-start; sleep 100000"]
              resources:
                requests:
                  cpu: 100m
                  memory: 128Mi
                  nvidia.com/gpu: "2"
                limits:
                  nvidia.com/gpu: "2"
EOF
}

pods_of() { kubectl -n $NS get pods -l volcano.sh/job-name=$1 -o wide --no-headers 2>/dev/null; }
count_running() { pods_of "$1" | awk '$3=="Running"' | wc -l; }

case "${1:-status}" in
setup)
  if [ ! -f "$ORIG" ]; then
    kubectl -n volcano-system get cm $CONF_CM -o jsonpath='{.data.volcano-scheduler\.conf}' >"$ORIG"
    echo "已备份原配置 → $ORIG"
  else
    echo "原配置已存在备份（$ORIG），不覆盖"
  fi
  NOW_H=$(date +%H); NOW_M=$(date +%M)
  # 窗口：从 5 分钟前开到 4 小时后（演示期间一直打开）
  WIN="$(date -d '-5 min' +%H:%M)-$(date -d '+4 hour' +%H:%M)"
  echo "1) 给 $TARGET_NODE_LABEL 的节点打 volcano.sh/revocable-zone=$NODE_REVOCABLE_ZONE"
  for n in $(kubectl get nodes -l "$TARGET_NODE_LABEL" -o jsonpath='{.items[*].metadata.name}'); do
    kubectl label node "$n" volcano.sh/revocable-zone=$NODE_REVOCABLE_ZONE --overwrite >/dev/null
    echo "   labeled $n"
  done
  echo "2) 装 tdm 插件（窗口 $WIN，evict.period=$EVICT_PERIOD）+ 补 shuffle action，重启调度器"
  write_conf "$WIN"
  echo "   已重启：$(kubectl -n volcano-system get pods -l name=volcano-scheduler -o jsonpath='{.items[0].status.phase}')"
  echo "3) 调度器是否真的加载了 tdm："
  kubectl -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep -i -m3 'tdm' || echo "   （日志里暂未出现 tdm 字样，下面 land 段能落地即说明生效）"
  ;;
land)
  echo "提交可撤销训练作业 $JOB（2 Pod × 2 卡 = 4 卡，preemptable=true，要求 az2）"
  kubectl -n $NS delete vcjob $JOB --ignore-not-found >/dev/null 2>&1
  apply_job "$JOB" yes
  for i in $(seq 1 24); do
    n=$(count_running "$JOB"); [ "$n" = "2" ] && break; sleep 5
  done
  pods_of "$JOB"
  echo "落地节点：$(pods_of "$JOB" | awk '{print $7}' | sort -u | tr '\n' ' ')"
  echo "作业状态：$(kubectl -n $NS get vcjob $JOB -o jsonpath='{.status.state.phase}')"
  ;;
plain)
  echo "提交对照作业 $PLAIN（同样要求 az2 与 4 卡，但**没有** preemptable 标注）"
  kubectl -n $NS delete vcjob $PLAIN --ignore-not-found >/dev/null 2>&1
  apply_job "$PLAIN" no
  sleep 25
  pods_of "$PLAIN" || echo "  （没有 Pod：Volcano 在 PodGroup 层就拒了）"
  echo "PodGroup 事件 / 调度器理由："
  kubectl -n $NS get podgroup $PLAIN -o jsonpath='{.status.conditions}{"\n"}' 2>/dev/null
  kubectl -n volcano-system logs deploy/volcano-scheduler --tail=400 | grep -i "$PLAIN" | tail -5
  kubectl -n volcano-system logs deploy/volcano-scheduler --tail=400 | grep -i 'revocable zone' | tail -3
  ;;
close)
  echo "模拟窗口关闭：把 $NODE_REVOCABLE_ZONE 的窗口改成 $(date -d '-40 min' +%H:%M)-$(date -d '-30 min' +%H:%M)（已过期）"
  WIN="$(date -d '-40 min' +%H:%M)-$(date -d '-30 min' +%H:%M)"
  write_conf "$WIN"
  echo "调度器已重启，开始观察（tdm.evict.period=$EVICT_PERIOD，job budget 按 minAvailable=2 → 每轮最多 2 个 Pod）"
  for i in $(seq 1 20); do
    printf '  t+%02ds running=%s pods:\n' $((i*6)) "$(count_running "$JOB")"
    pods_of "$JOB" | sed 's/^/    /'
    [ "$(count_running "$JOB")" = "0" ] && break
    sleep 6
  done
  echo "调度器日志（TDM / shuffle）："
  kubectl -n volcano-system logs deploy/volcano-scheduler --tail=300 | grep -i -E 'tdm|shuffle|revocable' | tail -8
  echo "作业状态：$(kubectl -n $NS get vcjob $JOB -o jsonpath='{.status.state.phase}')"
  ;;
reopen)
  echo "窗口重开：$(date -d '-10 min' +%H:%M)-$(date -d '+5 hour' +%H:%M)"
  WIN="$(date -d '-10 min' +%H:%M)-$(date -d '+5 hour' +%H:%M)"
  write_conf "$WIN"
  for i in $(seq 1 24); do
    n=$(count_running "$JOB"); echo "  t+$((i*5))s running=$n"; [ "$n" = "2" ] && break; sleep 5
  done
  pods_of "$JOB"
  echo "作业状态：$(kubectl -n $NS get vcjob $JOB -o jsonpath='{.status.state.phase}')"
  ;;
restore)
  echo "1) 摘掉 revocable 标签"
  for n in $(kubectl get nodes -l "volcano.sh/revocable-zone=$NODE_REVOCABLE_ZONE" -o jsonpath='{.items[*].metadata.name}'); do
    kubectl label node "$n" volcano.sh/revocable-zone- >/dev/null
    echo "   unlabeled $n"
  done
  echo "2) 还原调度器配置（去掉 tdm 与 shuffle）"
  if [ -f "$ORIG" ]; then
    kubectl -n volcano-system create configmap $CONF_CM --from-file=volcano-scheduler.conf="$ORIG" \
      --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    kubectl -n volcano-system rollout restart deploy/volcano-scheduler >/dev/null
    kubectl -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s >/dev/null
    echo "   已还原并重启"
  else
    echo "   ！找不到备份 $ORIG"
  fi
  echo "3) 删除演示作业"
  kubectl -n $NS delete vcjob $JOB $PLAIN --ignore-not-found >/dev/null 2>&1
  echo "4) 现状"
  bash "$0" status
  ;;
status)
  echo "--- 节点标签 ---"
  kubectl get nodes -o custom-columns='NAME:.metadata.name,ZONE:.metadata.labels.topology\.zone,REVOCABLE:.metadata.labels.volcano\.sh/revocable-zone'
  echo "--- 调度器插件 ---"
  kubectl -n volcano-system get cm $CONF_CM -o jsonpath='{.data.volcano-scheduler\.conf}' | grep -E 'name: (tdm|shuffle)|actions' || true
  echo "--- 演示作业 ---"
  kubectl -n $NS get vcjob 2>/dev/null | head -5
  echo "--- 坏 Pod（必须为 0，否则先清洗：UnexpectedAdmissionError 会污染节点账本，TDM 驱逐时会 panic）---"
  kubectl -n $NS get pods --no-headers | grep -c UnexpectedAdmissionError || true
  echo "--- 每节点空余 GPU ---"
  for n in gpu-node-01 gpu-node-02 gpu-node-03; do
    used=$(kubectl -n $NS get pods --field-selector spec.nodeName=$n,status.phase=Running -o jsonpath='{range .items[*]}{.spec.containers[*].resources.requests.nvidia\.com/gpu}{"\n"}{end}' | awk '{s+=$1} END{print s+0}')
    echo "   $n used=$used free=$((8-used))"
  done
  ;;
*)
  echo "用法：bash $0 setup|land|plain|close|reopen|restore|status"; exit 1;;
esac