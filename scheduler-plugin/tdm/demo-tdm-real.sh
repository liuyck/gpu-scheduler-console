#!/usr/bin/env bash
# TDM 潮汐调度演示 —— "tcp 节点白天关、晚上开"，用节点分时可用性表达
# 「白天推理优先、晚上训练优先」。
#
# 与本目录 test-tdm.sh 的区别：那个是自测（一次性 A→B→C），这个按讲解节奏分段，
# 每一步都能停下来讲，且只动一台机器（network.class=tcp 的 gpu-node-03）。
#
#   setup   备份调度器配置 + 装 tdm 插件（窗口 20:00-08:00，跨夜）+ 给 tcp 节点打 revocable 标签
#   day     演示加速：把窗口改成"已过期"，等价于白天 08:00 之后的状态
#   night   演示加速：把窗口改成"含当前时刻"，等价于 20:00 之后的状态
#   real    恢复真实口径窗口 20:00-08:00（演示完记得回到这个状态）
#   train   提交夜间训练作业（preemptable，2 Pod × 4 卡 = 8 卡，必须整组落在 tcp 节点）
#   infer   提交白天推理作业（不带 preemptable，落 az1 的 rdma 节点）
#   status  现状：节点标签 / 调度器插件 / 窗口 / 作业落点 / 空余卡
#   restore 还原：原配置、摘标签、删演示作业
#
# 用法：bash demo-tdm-real.sh setup|day|night|real|train|infer|status|restore
# 依赖：kubectl 能直连集群（服务器上 root 直接可用）
#
# 必须同时装 tdm 与 shuffle：tdm 只在 VictimTasksFn 里「报候选」，真正删 Pod 的是
# shuffle action（v1.12.0 里 ssn.VictimTasks() 的唯一调用者）。缺 shuffle 时窗口外
# 的 preemptable Pod 会一直 Running，日志里一条驱逐记录都没有（2026-12-17 实测过）。
# 历史坑：11 月那版 shuffle 曾在 9 卡脏账本上触发 Resource.Sub 断言 panic，
# 所以跑之前先把集群清干净，别在残留 Pod 上开 shuffle。
set -uo pipefail
NS=gpu-pool
ZONE=tcp-night                             # 借用方视角：夜间训练机房
NODE_SELECTOR="network.class=tcp"          # 只动 tcp 节点（本集群 = gpu-node-03）
NIGHT_WIN="20:00-08:00"                    # 真实口径：20:00 到次日 08:00（跨夜自动顺延）
WORK=/root/tdm-demo
CONF_CM=volcano-scheduler-configmap
ORIG="$WORK/scheduler.conf.orig"
TRAIN=tdm-tide-train
INFER=tdm-tide-infer
EVICT_PERIOD=20s                           # 演示用节流（生产建议 1m）

mkdir -p "$WORK"
conf_file() { echo "$WORK/scheduler.conf"; }

write_conf() { # write_conf <window>
  local win="$1"
  cat >"$(conf_file)" <<EOF
actions: "enqueue, allocate, backfill, preempt, reclaim"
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
          tdm.revocable-zone.$ZONE: "$win"
          tdm.evict.period: "$EVICT_PERIOD"
EOF
  kubectl -n volcano-system create configmap $CONF_CM \
    --from-file=volcano-scheduler.conf="$(conf_file)" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n volcano-system rollout restart deploy/volcano-scheduler >/dev/null
  kubectl -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s >/dev/null
}

apply_train() { # 夜间训练：必须 preemptable 才允许上 revocable 节点，整组 8 卡
  cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: $TRAIN
  namespace: $NS
  annotations:
    volcano.sh/preemptable: "true"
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
            volcano.sh/preemptable: "true"
        spec:
          schedulerName: volcano
          restartPolicy: Never
          nodeSelector:
            network.class: tcp
          containers:
            - name: worker
              image: busybox:1.36
              command: ["sh", "-c", "echo tdm-train-start; sleep 100000"]
              resources:
                requests:
                  cpu: 100m
                  memory: 128Mi
                  nvidia.com/gpu: "4"
                limits:
                  nvidia.com/gpu: "4"
EOF
}

apply_infer() { # 白天推理：不带 preemptable，天生上不了 revocable 节点，落 az1 的 rdma
  cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: $INFER
  namespace: $NS
spec:
  minAvailable: 1
  schedulerName: volcano
  priorityClassName: gpu-high
  queue: dept-a
  tasks:
    - name: worker
      replicas: 1
      template:
        spec:
          schedulerName: volcano
          restartPolicy: Never
          nodeSelector:
            network.class: rdma
          containers:
            - name: worker
              image: busybox:1.36
              command: ["sh", "-c", "echo tdm-infer-start; sleep 100000"]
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
nodes_of() { pods_of "$1" | awk '$3=="Running"{print $7}' | sort -u | tr '\n' ' '; }
cur_win() {
  kubectl -n volcano-system get cm $CONF_CM -o jsonpath='{.data.volcano-scheduler\.conf}' \
    | grep -o "tdm.revocable-zone.$ZONE: \"[^\"]*\"" | sed 's/.*: //'
}

case "${1:-status}" in
setup)
  if [ ! -f "$ORIG" ]; then
    kubectl -n volcano-system get cm $CONF_CM -o jsonpath='{.data.volcano-scheduler\.conf}' >"$ORIG"
    echo "已备份原配置 → $ORIG"
  else
    echo "原配置已有备份（$ORIG），不覆盖"
  fi
  echo "1) 只给 tcp 节点打标签 volcano.sh/revocable-zone=$ZONE"
  for n in $(kubectl get nodes -l "$NODE_SELECTOR" -o jsonpath='{.items[*].metadata.name}'); do
    kubectl label node "$n" volcano.sh/revocable-zone=$ZONE --overwrite >/dev/null
    echo "   labeled $n"
  done
  echo "2) 装 tdm 插件，窗口 $NIGHT_WIN（起始>结束 → 自动跨夜到次日），evict.period=$EVICT_PERIOD"
  write_conf "$NIGHT_WIN"
  echo "   调度器：$(kubectl -n volcano-system get pods -l name=volcano-scheduler -o jsonpath='{.items[0].status.phase}')"
  echo "3) 目录核对（窗口外该 zone 对所有任务不可调度，窗口内只收 preemptable）："
  kubectl -n volcano-system logs deploy/volcano-scheduler --tail=200 | grep -i 'revocable zone' | tail -3 || true
  ;;
day)
  WIN="$(date -d '-40 min' +%H:%M)-$(date -d '-30 min' +%H:%M)"
  echo "模拟白天：窗口 $NIGHT_WIN → $WIN（已过期），等价于 08:00 之后 tcp 节点关闭"
  write_conf "$WIN"
  echo "   tcp 节点对训练已关闭；上面跑着的 preemptable Pod 会在 tdm.evict.period 内被分批驱逐"
  ;;
night)
  WIN="$(date -d '-5 min' +%H:%M)-$(date -d '+5 hour' +%H:%M)"
  echo "模拟晚上：窗口 → $WIN（含当前时刻），等价于 20:00 之后 tcp 节点开放"
  write_conf "$WIN"
  ;;
real)
  echo "恢复真实口径窗口 $NIGHT_WIN"
  write_conf "$NIGHT_WIN"
  echo "   当前窗口：$(cur_win)"
  ;;
train)
  kubectl -n $NS delete vcjob $TRAIN --ignore-not-found >/dev/null 2>&1
  echo "提交夜间训练作业 $TRAIN（preemptable，2 Pod × 4 卡 = 8 卡，整组必须落在 tcp 节点）"
  apply_train
  for i in $(seq 1 24); do
    n=$(count_running "$TRAIN"); [ "$n" = "2" ] && break; sleep 5
  done
  pods_of "$TRAIN" | sed 's/^/   /'
  echo "   落地节点：$(nodes_of "$TRAIN")"
  if [ "$(count_running "$TRAIN")" = "0" ]; then
    echo "   0 个 Running —— 预期行为（窗口关闭：tcp 节点对训练关闭）"
    kubectl -n $NS get podgroup $TRAIN -o jsonpath='   PodGroup conditions: {.status.conditions}{"\n"}' 2>/dev/null
    kubectl -n volcano-system logs deploy/volcano-scheduler --tail=300 | grep -i "$TRAIN" | tail -3 | sed 's/^/   /'
  fi
  ;;
infer)
  kubectl -n $NS delete vcjob $INFER --ignore-not-found >/dev/null 2>&1
  echo "提交白天推理作业 $INFER（不带 preemptable，只允许 rdma 节点）"
  apply_infer
  for i in $(seq 1 12); do
    n=$(count_running "$INFER"); [ "$n" = "1" ] && break; sleep 5
  done
  pods_of "$INFER" | sed 's/^/   /'
  echo "   落地节点：$(nodes_of "$INFER")（应为 gpu-node-01/02，与 tcp 窗口无关）"
  ;;
status)
  echo "--- 节点标签 ---"
  kubectl get nodes -o custom-columns='NAME:.metadata.name,ZONE:.metadata.labels.topology\.zone,NET:.metadata.labels.network\.class,REVOCABLE:.metadata.labels.volcano\.sh/revocable-zone'
  echo "--- 调度器插件与窗口 ---"
  kubectl -n volcano-system get cm $CONF_CM -o jsonpath='{.data.volcano-scheduler\.conf}' | grep -E 'name: tdm|revocable-zone|actions' || true
  echo "--- 演示作业 ---"
  kubectl -n $NS get vcjob 2>/dev/null | grep -E "NAME|$TRAIN|$INFER" || true
  echo "--- 坏 Pod（必须为 0）---"
  kubectl -n $NS get pods --no-headers | grep -c UnexpectedAdmissionError || true
  echo "--- 每节点空余 GPU ---"
  for n in gpu-node-01 gpu-node-02 gpu-node-03; do
    used=$(kubectl -n $NS get pods --field-selector spec.nodeName=$n,status.phase=Running \
      -o jsonpath='{range .items[*]}{.spec.containers[*].resources.requests.nvidia\.com/gpu}{"\n"}{end}' \
      | awk '{s+=$1} END{print s+0}')
    echo "   $n used=$used free=$((8-used))"
  done
  ;;
restore)
  echo "1) 摘掉 tcp 节点的 revocable 标签"
  for n in $(kubectl get nodes -l "volcano.sh/revocable-zone=$ZONE" -o jsonpath='{.items[*].metadata.name}'); do
    kubectl label node "$n" volcano.sh/revocable-zone- >/dev/null
    echo "   unlabeled $n"
  done
  echo "2) 还原调度器配置（去掉 tdm）"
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
  kubectl -n $NS delete vcjob $TRAIN $INFER --ignore-not-found >/dev/null 2>&1
  echo "4) 现状"
  bash "$0" status
  ;;
*)
  echo "用法：bash $0 setup|day|night|real|train|infer|status|restore"; exit 1;;
esac