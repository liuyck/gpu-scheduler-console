#!/usr/bin/env bash
# 演示脚本：按作业 README 的 A~J 逐段跑，每一段都「先造状态，再给验证命令」。
#
#   bash scripts/demo.sh all       # 从头到尾（交互式，每段之间回车继续）
#   bash scripts/demo.sh b         # 只跑某一段
#   bash scripts/demo.sh reset     # 清空所有演示负载并把队列恢复 Open
#   bash scripts/demo.sh status    # 当前集群负载快照
#
# 段与作业模块的对应关系：
#   a=A 加速卡环境   b=B 业务负载真由 Volcano 调度   c=C 配额硬上限
#   d=D 借用与回收   e=E gang 全 Pending             f=F 四类排队原因
#   g=G 置顶/驱逐/冻结                              h=H 自定义插件生效
#   i=I TDM 分时复用                                j=J Kueue 准入与 Volcano 放置分离
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

API="http://127.0.0.1${CONSOLE_ADDR}"
INTERACTIVE="${INTERACTIVE:-1}"

api_get()  { curl -sf "$API$1" || die "控制台无响应，先跑 scripts/up.sh"; }
api_post() {
  local path="$1" body="$2"
  if [ -z "$body" ]; then body='{}'; fi
  curl -sf -X POST -H 'Content-Type: application/json' -d "$body" "$API$path" || warn "POST $path 失败"
  echo
}

pause() {
  [ "$INTERACTIVE" = "1" ] || return 0
  printf '\n%s  （回车继续，Ctrl-C 退出）%s' "$C_WARN" "$C_RESET"
  read -r _ || true
}

banner() {
  printf '\n%s%s%s\n' "$C_INFO" "════════════════════════════════════════════════════════════" "$C_RESET"
  printf '%s  %s%s\n' "$C_INFO" "$*" "$C_RESET"
  printf '%s%s%s\n' "$C_INFO" "════════════════════════════════════════════════════════════" "$C_RESET"
}

# 两种作业形态都要认：老 demo 是 vcjob（Pod 带 volcano.sh/job-name），改成 Kueue 准入后
# 演示作业是 batch Job + 预先建好的 PodGroup，Pod 只带 k8s 原生的 job-name。
pods_running() { _pods_of "$1" | grep -c ' Running' || true; }
pods_total()   { _pods_of "$1" | wc -l | tr -d ' '; }
_pods_of() {
  local out
  out=$(kube -n "$NS" get pods -l "volcano.sh/job-name=$1" --no-headers 2>/dev/null)
  [ -z "$out" ] && out=$(kube -n "$NS" get pods -l "job-name=$1" --no-headers 2>/dev/null)
  printf '%s' "$out"
}

wait_running() { # wait_running <job> <期望 Pod 数> [超时]
  local job="$1" want="$2" tmo="${3:-180}" i=0
  printf '   等待 %s 起来 %s 个 Pod ' "$job" "$want"
  while [ "$(pods_running "$job")" -lt "$want" ]; do
    i=$((i + 3))
    [ "$i" -ge "$tmo" ] && { printf '\n'; warn "$job 超时仍未达到 $want 个 Running（这段失败时看 podgroup 事件）"; return 0; }
    printf '.'; sleep 3
  done
  printf ' ok\n'
}

reset_workloads() {
  log "清空演示负载并恢复队列"
  kube -n "$NS" delete vcjob --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kube -n "$NS" delete job --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
  for q in dept-a dept-b dept-c dept-d; do
    kube patch queue "$q" --type=merge -p '{"spec":{"state":"Open"}}' >/dev/null 2>&1 || true
  done
  sleep 4
  for n in $(kube get nodes -l '!node-role.kubernetes.io/control-plane' -o jsonpath='{.items[*].metadata.name}'); do
    kube label node "$n" volcano.sh/revocable-zone- volcano.sh/revocable-node- >/dev/null 2>&1 || true
  done
  ok "已清空"
}

free_cards() {
  local total used
  total=$(kube get nodes -l '!node-role.kubernetes.io/control-plane' \
    -o jsonpath='{range .items[*]}{.status.allocatable.nvidia\.com/gpu}{"\n"}{end}' 2>/dev/null \
    | awk '{s+=$1} END{print s+0}')
  used=$(kube -n "$NS" get pods \
    -o jsonpath='{range .items[*]}{.spec.containers[*].resources.limits.nvidia\.com/gpu}{"\n"}{end}' 2>/dev/null \
    | awk '{s+=$1} END{print s+0}')
  echo "$(( ${total:-0} - ${used:-0} ))"
}

# ---------------------------------------------------------------- A
seg_a() {
  banner "A · 带加速卡的可用环境"
  log "每台 worker 上报的 nvidia.com/gpu："
  show_cmd "kubectl get nodes -o custom-columns=NODE:.metadata.name,GPU:.status.allocatable.nvidia\\.com/gpu,ZONE:.metadata.labels.topology\\.zone"
  kube get nodes -o custom-columns='NODE:.metadata.name,GPU:.status.allocatable.nvidia\.com/gpu,NET:.metadata.labels.network\.class,ZONE:.metadata.labels.topology\.zone'
  log "假卡由 device plugin 提供（DaemonSet 常驻，数量来自 device manager 的真实注册，不是 patch node.status）"
  show_cmd "kubectl -n kube-system get ds fake-gpu-plugin"
  kube -n kube-system get ds fake-gpu-plugin
  log "任务真的在跑："
  kube -n "$NS" get pods -o wide | head -n 12
  pause
}

# ---------------------------------------------------------------- B
seg_b() {
  banner "B · 证明业务负载由 Volcano 调度（不是默认调度器）"
  reset_workloads
  kube apply -f "$ROOT/deploy/demo/01-baseline.yaml" >/dev/null
  wait_running ft-0918 4
  wait_running train-llm-01 1
  log "证据 1：Pod 的 spec.schedulerName 是 volcano"
  show_cmd "kubectl -n gpu-pool get pods -o custom-columns=NAME:.metadata.name,SCHEDULER:.spec.schedulerName,NODE:.spec.nodeName"
  kube -n "$NS" get pods -o custom-columns='NAME:.metadata.name,SCHEDULER:.spec.schedulerName,NODE:.spec.nodeName'
  log "证据 2：每个 VolcanoJob 都有对应的 PodGroup（gang 的载体，默认调度器没有这个概念）"
  show_cmd "kubectl -n gpu-pool get podgroup"
  kube -n "$NS" get podgroup
  log "证据 3：scheduler 日志里能看到作业级决策"
  show_cmd "kubectl -n volcano-system logs deploy/volcano-scheduler --tail=40 | grep -E 'ft-0918|zoneaware'"
  kube -n volcano-system logs deploy/volcano-scheduler --tail=200 2>/dev/null | grep -E 'ft-0918|zoneaware' | tail -n 8 || true
  log "对照实验：把某个 Job 的 schedulerName 改成 default-scheduler 再提交，它就不会有 PodGroup、也不会走 gang；"
  log "          demo 里不真做这一步，避免污染环境，验收时可现场演示。"
  pause
}

# ---------------------------------------------------------------- C
seg_c() {
  banner "C · 配额硬上限：dept-a 满额只排队，不影响别人"
  kube apply -f "$ROOT/deploy/demo/02-quota-pending.yaml" >/dev/null
  sleep 8
  show_cmd "kubectl get queue dept-a"
  kube get queue dept-a
  show_cmd "kubectl -n gpu-pool get podgroup train-multimodal -o yaml | grep -A3 conditions"
  kube -n "$NS" get podgroup train-multimodal -o yaml 2>/dev/null | grep -A6 'conditions:' || true
  log "dept-a 已用 8/8 卡，新作业排队；此时 dept-b/c/d 的任务状态不变："
  show_cmd "kubectl -n gpu-pool get job,podgroup"
  kube -n "$NS" get job,podgroup
  pause
}

# ---------------------------------------------------------------- D
seg_d() {
  banner "D · 借用与回收的完整往返"
  reset_workloads
  log "第一步：铺满 24 卡（dept-c 借到 6 卡 = capability 上沿，dept-d 0 卡）"
  kube apply -f "$ROOT/deploy/demo/06-d-borrow-base.yaml" >/dev/null
  wait_running d-c-borrow 4
  wait_running d-platform 6
  show_cmd "kubectl get queue"
  kube get queue
  log "空闲卡：$(free_cards) 张（应接近 0）"
  pause
  log "第二步：dept-d 提交 3 卡作业，触发 reclaim 从 dept-c 回收"
  kube apply -f "$ROOT/deploy/demo/07-reclaim.yaml" >/dev/null
  wait_running d-reclaim 3 120 || true
  sleep 5
  show_cmd "kubectl get queue"
  kube get queue
  show_cmd "kubectl -n gpu-pool get job,podgroup"
  kube -n "$NS" get job,podgroup
  log "控制台事件时间线里会同时出现：dept-c 被驱逐的 Pod、dept-d 拿到卡、以及 Volcano 的 reclaim 记录。"
  pause
}

# ---------------------------------------------------------------- E
seg_e() {
  banner "E · gang：minMember=4 而只剩 2 张卡时全 Pending"
  reset_workloads
  kube apply -f "$ROOT/deploy/demo/01-baseline.yaml" >/dev/null
  wait_running ft-0918 4
  kube apply -f "$ROOT/deploy/demo/09-fill-22.yaml" >/dev/null
  wait_running platform-fill-6 6
  log "空闲卡：$(free_cards) 张"
  kube apply -f "$ROOT/deploy/demo/03-gang-pending.yaml" >/dev/null
  sleep 10
  show_cmd "kubectl -n gpu-pool get pods -l job-name=ocr-batch-01"
  _pods_of ocr-batch-01 || true
  log "0/4 Running —— 没有出现「先起两个」的半成品，这就是 gang"
  show_cmd "kubectl -n gpu-pool get podgroup ocr-batch-01 -o jsonpath='{.status.conditions}'"
  kube -n "$NS" get podgroup ocr-batch-01 -o jsonpath='{.status.conditions}'; echo
  log "对照实验：把 PodGroup 的 minMember 改成 2，立刻能起 2 个 Pod"
  show_cmd "kubectl -n gpu-pool patch podgroup ocr-batch-01 --type=merge -p '{\"spec\":{\"minMember\":2}}'"
  pause
}

# ---------------------------------------------------------------- F
seg_f() {
  banner "F · 区分四类排队原因"
  reset_workloads
  kube apply -f "$ROOT/deploy/demo/01-baseline.yaml" >/dev/null
  wait_running ft-0918 4
  kube apply -f "$ROOT/deploy/demo/09-fill-22.yaml" >/dev/null
  wait_running platform-fill-6 6
  kube apply -f "$ROOT/deploy/demo/02-quota-pending.yaml" >/dev/null   # 配额不足
  kube apply -f "$ROOT/deploy/demo/03-gang-pending.yaml" >/dev/null     # gang 无法满足
  kube apply -f "$ROOT/deploy/demo/04-affinity-pending.yaml" >/dev/null # 亲和性不满足
  kube patch queue dept-d --type=merge -p '{"spec":{"state":"Closed"}}' >/dev/null
  kube apply -f "$ROOT/deploy/demo/05-frozen-pending.yaml" >/dev/null   # 队列冻结
  sleep 10
  show_cmd "kubectl -n gpu-pool get podgroup"
  kube -n "$NS" get podgroup
  log "四类原因在控制台「排队原因」弹窗里分别给出证据链："
  echo "    配额不足      → clusterqueue cq-dept-a 的 flavorsReservation = nominalQuota = 8，作业停在 WaitingForQuota"
  echo "    gang 无法满足 → podgroup.minMember 4 > 集群空闲 2"
  echo "    亲和性不满足  → nodeSelector topology.zone=az3 在集群里没有匹配节点"
  echo "    队列冻结      → queue.dept-d.spec.state = Closed + cq-dept-d.stopPolicy = Hold（已跑的任务不受影响）"
  api_get "/api/jobs" | tr '{' '\n' | grep -E '"(train-multimodal|ocr-batch-01|affinity-miss|eval-suite)"' | sed 's/^/    /' || true
  kube patch queue dept-d --type=merge -p '{"spec":{"state":"Open"}}' >/dev/null
  pause
}

# ---------------------------------------------------------------- G
seg_g() {
  banner "G · 三项手动干预真实生效"
  reset_workloads
  kube apply -f "$ROOT/deploy/demo/06-d-borrow-base.yaml" >/dev/null
  wait_running d-c-borrow 4
  wait_running d-platform 6
  kube apply -f "$ROOT/deploy/demo/10-g-interventions.yaml" >/dev/null
  sleep 8
  log "集群此刻是满的，g-low-1 / g-low-2 都在排队："
  kube -n "$NS" get pods -l volcano.sh/job-name=g-low-1 --no-headers || true
  kube -n "$NS" get pods -l volcano.sh/job-name=g-low-2 --no-headers || true

  log "① 置顶：通过控制台 API 把 g-low-2 提到 gpu-urgent"
  show_cmd "curl -X POST $API/api/jobs/gpu-pool/g-low-2/priority -d '{\"priorityClass\":\"gpu-urgent\"}'"
  api_post "/api/jobs/$NS/g-low-2/priority" '{"priorityClass":"gpu-urgent"}'
  log "② 腾出一张卡（删掉平台作业的一个 Pod），看谁先拿到"
  victim=$(kube -n "$NS" get pods -l volcano.sh/job-name=d-platform --no-headers | head -n1 | awk '{print $1}')
  kube -n "$NS" delete pod "$victim" >/dev/null
  sleep 12
  show_cmd "kubectl -n gpu-pool get pods -l volcano.sh/job-name=g-low-2"
  kube -n "$NS" get pods -l volcano.sh/job-name=g-low-2 --no-headers || true
  log "被置顶的 g-low-2 先拿到卡（对照组 g-low-1 仍 Pending）"

  log "③ 驱逐：通过控制台驱逐 d-c-borrow，Pod 被删后作业重新进入排队"
  show_cmd "curl -X POST $API/api/jobs/gpu-pool/d-c-borrow/evict"
  api_post "/api/jobs/$NS/d-c-borrow/evict"
  sleep 8
  kube -n "$NS" get pods -l volcano.sh/job-name=d-c-borrow --no-headers || true

  log "④ 冻结：把 dept-c 置为 Closed，新任务进不了 enqueue，已在跑的照旧"
  api_post "/api/queues/dept-c/state" '{"state":"Closed"}'
  kube apply -f "$ROOT/deploy/demo/11-g-frozen.yaml" >/dev/null
  sleep 6
  kube get queue dept-c -o jsonpath='{.spec.state}'; echo "  ← dept-c 当前 state"
  kube -n "$NS" get pods -l volcano.sh/job-name=g-low-3 --no-headers 2>/dev/null || echo "    g-low-3 没有 Pod（冻结队列的新任务连 enqueue 都进不去）"
  api_post "/api/queues/dept-c/state" '{"state":"Open"}'
  ok "三项干预都通过真实 API 写入集群，没有一条是前端假动作"
  pause
}

# ---------------------------------------------------------------- H
seg_h() {
  banner "H · 自定义 Volcano 插件（zoneaware）打分生效"
  log "节点标签（插件打分的依据）："
  show_cmd "kubectl get nodes -L topology.zone -L network.class"
  kube get nodes -L topology.zone -L network.class
  log "插件确实被加载："
  show_cmd "kubectl -n volcano-system logs deploy/volcano-scheduler | grep -c zoneaware"
  kube -n volcano-system logs deploy/volcano-scheduler --tail=2000 2>/dev/null | grep -c zoneaware || true
  reset_workloads
  kube apply -f "$ROOT/deploy/demo/01-baseline.yaml" >/dev/null
  wait_running ft-0918 4
  wait_running data-prep 1
  log "data-prep 声明了 preferred-zone=az2，落点应该落在 az2："
  show_cmd "kubectl -n gpu-pool get pods -l volcano.sh/job-name=data-prep -o wide"
  kube -n "$NS" get pods -l volcano.sh/job-name=data-prep -o wide || true
  log "对照：ft-0918 声明 az1+rdma，落点在 az1/rdma 节点："
  kube -n "$NS" get pods -l volcano.sh/job-name=ft-0918 -o wide | head -n 3 || true
  log "打分实现见 scheduler-plugin/zoneaware/zoneaware.go（zone 60 分 + network 40 分，revocable 节点扣 50）"
  pause
}

# ---------------------------------------------------------------- I
seg_i() {
  banner "I · TDM 分时复用：白天推理优先 / 夜间训练优先"
  log "设计：推理池 az1（2 台）白天归线上推理独占，20:00-08:00 借给 K8s；"
  log "      训练池 az2（1 台）夜间归训练独占，08:00-20:00 借给 K8s。"
  log "现在开始演示「借出」："
  bash "$ROOT/scripts/tdm.sh" on
  pause
  log "接下来演示「窗口关闭」，观察运行中实例怎么被处理："
  bash "$ROOT/scripts/tdm.sh" close
  pause
  bash "$ROOT/scripts/tdm.sh" off
}

# ---------------------------------------------------------------- J
seg_j() {
  banner "J · Kueue（准入）与 Volcano（放置）共存"
  log "Kueue 的 ClusterQueue 配额 8 卡，Volcano 的队列配额另算一套账"
  kube get clusterqueue cq-gpu-platform -o jsonpath='{.spec.resourceGroups[0].flavors[0].resources[0]}'; echo
  log "① 8 卡以内的作业：Kueue 准入 → 放开 suspend → Volcano gang 放置"
  kube apply -f "$ROOT/deploy/kueue/30-demo-job.yaml" >/dev/null
  sleep 12
  show_cmd "kubectl -n gpu-pool get workloads"
  kube -n "$NS" get workloads 2>/dev/null || kube get workloads -A | head || true
  show_cmd "kubectl -n gpu-pool get job kueue-infer-4p -o jsonpath='{.spec.suspend}'"
  kube -n "$NS" get job kueue-infer-4p -o jsonpath='{.spec.suspend}'; echo "  ← 0 表示已被 Kueue 放开"
  kube -n "$NS" get pods -l job-name=kueue-infer-4p -o wide || true
  log "② 超配额的作业：连 Pod 都不会被创建（Volcano 完全看不到它）"
  kube apply -f "$ROOT/deploy/kueue/31-over-quota-job.yaml" >/dev/null
  sleep 10
  show_cmd "kubectl -n gpu-pool get workloads"
  kube -n "$NS" get workloads 2>/dev/null || true
  show_cmd "kubectl -n gpu-pool get pods -l job-name=kueue-overquota"
  kube -n "$NS" get pods -l job-name=kueue-overquota --no-headers 2>/dev/null || echo "    (没有 Pod —— 这就是准入先于放置)"
  pause
}

status() {
  banner "当前状态"
  kube get queue
  kube -n "$NS" get job,podgroup 2>/dev/null || true
  kube -n "$NS" get podgroup 2>/dev/null || true
  log "空闲卡：$(free_cards) 张"
}

cmd="${1:-all}"
case "$cmd" in
reset) reset_workloads ;;
status) status ;;
a) seg_a ;;
b) seg_b ;;
c) seg_c ;;
d) seg_d ;;
e) seg_e ;;
f) seg_f ;;
g) seg_g ;;
h) seg_h ;;
i) seg_i ;;
j) seg_j ;;
all)
  seg_a; seg_b; seg_c; seg_d; seg_e; seg_f; seg_g; seg_h; seg_i; seg_j
  banner "全部演示结束"
  status
  ;;
*) die "未知段：$cmd（可用：a b c d e f g h i j all reset status）" ;;
esac