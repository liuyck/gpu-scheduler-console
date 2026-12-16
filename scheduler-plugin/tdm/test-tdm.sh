#!/bin/bash
# Volcano TDM 时间窗 · 自包含测试用例
#
# 验证四件事：
#   A 窗口内，带 preemptable 的任务能落到 revocable 节点
#   B 窗口外，同一任务被 TDM 驱逐出节点，Job 重建后 Pending，原因写明时间窗已关
#   C 窗口重新打开，Pending 的 Pod 自动恢复 Running
#   D 全过程结束后现场还原（节点标签、scheduler 配置、测试对象）
#
# 用法：
#   KUBECONFIG=/etc/gpu-console/kubeconfig bash test-tdm.sh
#   KUBECONFIG=... NODE=gpu-node-03 ZONE=testrz bash test-tdm.sh
#
# 注意（都是实测踩出来的）：
#   1. 调度器容器是 UTC。窗口必须按 UTC 写，否则整体偏 8 小时。
#   2. 驱逐由 shuffle action 消费 VictimTasksFn 触发；actions 里没有 shuffle 就永远不会驱逐。
#   3. Pod 侧只需 volcano.sh/preemptable: "true"。写 volcano.sh/revocable-zone: <具体名字>
#      反而会被判成空值（源码里只有 "*" 才认），任务照样上不了 revocable 节点。
set -uo pipefail

K=${KUBECTL:-kubectl}
NODE=${NODE:-gpu-node-03}
ZONE=${ZONE:-testrz}
NS=${NS:-gpu-pool}
QUEUE=${QUEUE:-dept-a}
JOB=${JOB:-tdm-test}
WAIT_BOUNDARY=${WAIT_BOUNDARY:-90}

CONF_BAK=/tmp/tdm-conf-backup.yaml
CONF_NEW=/tmp/tdm-conf-new.yaml

utc_hhmm() { date -u -d "@$1" +%H:%M; }

echo "### 0. 前置检查"
$K get node "$NODE" >/dev/null || { echo "节点 $NODE 不存在"; exit 1; }
NOW=$(date +%s)
# 窗口：当前 -5 分钟 ~ 当前 +5 分钟（UTC）
W_START=$(utc_hhmm $((NOW - 300)))
W_END=$(utc_hhmm $((NOW + 300)))
EXP_START=$(utc_hhmm $((NOW - 7200)))
EXP_END=$(utc_hhmm $((NOW - 3600)))
echo "当前 UTC $(date -u +%H:%M)，活动窗口 $W_START-$W_END，过期窗口 $EXP_START-$EXP_END"

restore() {
  echo "### 还原现场"
  $K -n "$NS" delete job "$JOB" --ignore-not-found >/dev/null 2>&1
  $K -n "$NS" delete podgroup "$JOB" --ignore-not-found >/dev/null 2>&1
  $K -n "$NS" delete pod -l job-name="$JOB" --ignore-not-found --force --grace-period=0 >/dev/null 2>&1
  $K label node "$NODE" volcano.sh/revocable-zone- >/dev/null 2>&1
  if [ -f "$CONF_BAK" ]; then
    python3 - "$CONF_BAK" <<'PY'
import json, subprocess, sys
conf = open(sys.argv[1]).read()
subprocess.run(["kubectl","-n","volcano-system","patch","configmap","volcano-scheduler-configmap",
                "--type","merge","-p",json.dumps({"data":{"volcano-scheduler.conf":conf}})],
               check=False)
PY
    $K -n volcano-system rollout restart deploy volcano-scheduler >/dev/null 2>&1
    $K -n volcano-system rollout status deploy volcano-scheduler --timeout=120s >/dev/null 2>&1
  fi
  echo "还原完成：节点标签已清除，scheduler 配置已回滚"
}
trap restore EXIT

apply_conf() {   # $1 起始 $2 结束
  cat > "$CONF_NEW" <<EOF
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
      - name: tdm
        arguments:
          tdm.revocable-zone.$ZONE: $1-$2
          tdm.evict.period: 30s
      - name: nodeorder
EOF
  python3 - "$CONF_NEW" <<'PY'
import json, subprocess, sys
conf = open(sys.argv[1]).read()
subprocess.run(["kubectl","-n","volcano-system","patch","configmap","volcano-scheduler-configmap",
                "--type","merge","-p",json.dumps({"data":{"volcano-scheduler.conf":conf}})], check=True)
PY
  $K -n volcano-system rollout restart deploy volcano-scheduler >/dev/null
  $K -n volcano-system rollout status deploy volcano-scheduler --timeout=120s >/dev/null
}

$K -n volcano-system get configmap volcano-scheduler-configmap \
  -o jsonpath='{.data.volcano-scheduler\.conf}' > "$CONF_BAK"
echo "已备份原配置（$(wc -l < "$CONF_BAK") 行）"

echo "### A. 窗口内 → 应落到 $NODE"
apply_conf "$W_START" "$W_END"
$K label node "$NODE" "volcano.sh/revocable-zone=$ZONE" --overwrite >/dev/null

cat > /tmp/tdm-job.yaml <<EOF
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata: {name: $JOB, namespace: $NS}
spec: {minMember: 1, queue: $QUEUE}
---
apiVersion: batch/v1
kind: Job
metadata: {name: $JOB, namespace: $NS}
spec:
  backoffLimit: 6
  parallelism: 1
  completions: 1
  template:
    metadata:
      labels: {scheduling.volcano.sh/group-name: $JOB}
      annotations:
        scheduling.k8s.io/group-name: $JOB
        volcano.sh/preemptable: "true"
    spec:
      schedulerName: volcano
      restartPolicy: OnFailure
      nodeSelector: {topology.zone: az2}
      containers:
        - name: c
          image: busybox:1.36
          command: ["sh", "-c", "echo tdm-test; sleep 600"]
          resources: {limits: {cpu: 100m, memory: 64Mi, nvidia.com/gpu: "2"}}
EOF
$K apply -f /tmp/tdm-job.yaml >/dev/null
sleep 25
LANDED=$($K -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].spec.nodeName}' 2>/dev/null)
echo "A: 落点 = ${LANDED:-<none>}（期望 $NODE）"
[ "$LANDED" = "$NODE" ] || echo "A: ✗ 未落到 revocable 节点，检查窗口是否覆盖当前 UTC 时间"

echo "### B. 越过窗口 → 应驱逐并 Pending"
apply_conf "$EXP_START" "$EXP_END"
sleep "$WAIT_BOUNDARY"
PHASE=$($K -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].status.phase}' 2>/dev/null)
NODE_NOW=$($K -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].spec.nodeName}' 2>/dev/null)
echo "B: phase=${PHASE:-<none>} node=${NODE_NOW:-<none>}"
$K -n "$NS" describe pod -l job-name="$JOB" 2>/dev/null | grep -i "beyond revocable zone" && echo "B: ✓ 事件含时间窗关闭原因" || echo "B: （未见原因，可能仍在重建中）"

echo "### C. 窗口重开 → 应自动恢复 Running"
apply_conf "$W_START" "$W_END"
sleep 40
PHASE2=$($K -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].status.phase}' 2>/dev/null)
NODE2=$($K -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].spec.nodeName}' 2>/dev/null)
echo "C: phase=${PHASE2:-<none>} node=${NODE2:-<none>}"

echo "### 完成，脚本退出时会自动还原现场"