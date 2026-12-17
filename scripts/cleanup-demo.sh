#!/usr/bin/env bash
# 演示前清场：把 gpu-pool 里上一轮留下的作业、Pod、PodGroup、Workload 清干净，
# 让「新建一个作业 → 看准入 → 看落地」从一个确定的状态开始。
#
# 为什么需要它：控制台的「驱逐」是「退出调度」（Job suspend + Workload active=false），
# 对象全都还在，占着队列视图、PodGroup 条件和历史事件；演示时一打开页面就是十几条
# 「已驱逐 / 待准入」，讲不清哪条是本次演示。清场 = 真的删掉这些对象。
#
# 用法：
#   bash scripts/cleanup-demo.sh                 # 只体检，打印将删什么，不动手
#   bash scripts/cleanup-demo.sh --yes           # 真删（删 gpu-pool 下所有 batch Job）
#   bash scripts/cleanup-demo.sh --yes --keep aat1,aat2   # 保留指定作业
#   bash scripts/cleanup-demo.sh --yes --tdm 20:00-08:00  # 连同 TDM 窗口改回演示口径
#   bash scripts/cleanup-demo.sh --yes --tdm off          # 关掉潮汐（摘标签 + 摘插件）
#
# 注意：删除是终态，作业跑过的东西（Pod、日志）不会保留；被保留的作业不受影响。
set -uo pipefail

NS="${NS:-gpu-pool}"
API="${API:-http://127.0.0.1:8080}"
ZONE="${ZONE:-tcp-night}"
SELECTOR="${SELECTOR:-network.class=tcp}"
APPLY=0
KEEP=""
TDM_SET=""

while [ $# -gt 0 ]; do
  case "$1" in
    --yes|-y) APPLY=1 ;;
    --keep) KEEP="${2:-}"; shift ;;
    --tdm) TDM_SET="${2:-}"; shift ;;
    --ns) NS="${2:-}"; shift ;;
    -h|--help) sed -n '1,25p' "$0"; exit 0 ;;
    *) echo "未知参数：$1（-h 看用法）" >&2; exit 2 ;;
  esac
  shift
done

say()  { printf '%s\n' "$*"; }
head_() { printf '\n== %s ==\n' "$*"; }

keep_list() {
  # 把 a,b 拆成一串名字，供逐个比对。
  # 不能用 `kubectl delete job -l metadata.name!=x`：metadata.name 不是标签，
  # 这条选择器会把所有作业都匹配上，连要保留的一起删（实测踩过）。
  # 必须带换行：printf 不带 \n 时 `while read` 读到 EOF 前不会执行循环体，
  # 保留名单会静默失效、把要留的作业一起删掉（实测踩过）。
  printf '%s\n' "$KEEP" | tr ',' '\n'
}

is_kept() {
  local want="$1" n
  while read -r n; do
    [ -n "$n" ] && [ "$n" = "$want" ] && return 0
  done < <(keep_list)
  return 1
}

# ---------------------------------------------------------------- 体检
head_ "1. 作业（Job）"
JOBS_ALL=$(kubectl -n "$NS" get jobs -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.suspend}{"\t"}{.status.active}{"\n"}{end}' 2>/dev/null)
if [ -z "$JOBS_ALL" ]; then
  say "（无）"
else
  printf '%-16s %-10s %s\n' NAME SUSPEND ACTIVE
  printf '%s\n' "$JOBS_ALL" | while IFS=$'\t' read -r n s a; do
    [ -z "$n" ] && continue
    printf '%-16s %-10s %s\n' "$n" "${s:-<none>}" "${a:-<none>}"
  done
fi

head_ "2. 队列占用与配额（演示起点应接近 0）"
kubectl -n gpu-pool get clusterqueue -o json 2>/dev/null | python3 -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception: sys.exit()
for c in d.get("items",[]):
    used=c.get("status",{}).get("flavorsUsage") or []
    tot=0
    for f in used:
        for r in f.get("resources",[]):
            if r.get("name")=="nvidia.com/gpu": tot+=int(r.get("total","0").rstrip("m") or 0)
    print("%-16s gpu 已用 %s" % (c["metadata"]["name"], tot))
' || true

head_ "3. 孤儿对象（宿主已没了的 PodGroup / Pod / Workload）"
ORPHAN_PG=$(kubectl -n "$NS" get podgroup -o json | python3 -c '
import json,sys
d=json.load(sys.stdin)
print(" ".join(x["metadata"]["name"] for x in d["items"] if not x["metadata"].get("ownerReferences")))
' 2>/dev/null)
ORPHAN_POD=$(kubectl -n "$NS" get pods -o json | python3 -c '
import json,sys
d=json.load(sys.stdin)
out=[]
for p in d["items"]:
    if p["metadata"].get("ownerReferences"): continue
    if p["status"].get("phase") in ("Succeeded","Failed"): continue
    out.append(p["metadata"]["name"])
print(" ".join(out))
' 2>/dev/null)
ORPHAN_WL=$(kubectl -n "$NS" get workload -o json | python3 -c '
import json,sys
d=json.load(sys.stdin)
print(" ".join(x["metadata"]["name"] for x in d["items"] if not x["metadata"].get("ownerReferences")))
' 2>/dev/null)
say "PodGroup: ${ORPHAN_PG:-（无）}"
say "Pod     : ${ORPHAN_POD:-（无）}"
say "Workload: ${ORPHAN_WL:-（无）}"

head_ "4. TDM 现状"
curl -s -m 8 "$API/api/tdm?selector=$SELECTOR" 2>/dev/null | python3 -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception:
    print("（控制台接口不可达，跳过）"); sys.exit()
st=d.get("state",d)
w=st.get("window",{})
print("启用=%s 窗口=%s-%s 在窗口内=%s 下次切换=%s 节点=%s" % (
    st.get("enabled"), w.get("start"), w.get("end"), st.get("inWindow"), st.get("nextSwitch"), ",".join(st.get("nodes") or []) or "无"))
' 2>/dev/null || say "（控制台接口不可达，跳过）"

# ---------------------------------------------------------------- 动手
if [ "$APPLY" != "1" ]; then
  say ""
  say "以上是体检结果，未做任何改动。确认无误后加 --yes 再跑一次。"
  exit 0
fi

head_ "5. 删掉作业（Job 控制器会停止重建 Pod，Pod 随之回收）"
if [ -n "$KEEP" ]; then
  say "保留：$KEEP"
fi
DELETED=0
while read -r n; do
  [ -z "$n" ] && continue
  if is_kept "$n"; then
    say "跳过 $n（--keep）"
    continue
  fi
  if kubectl -n "$NS" delete job "$n" --cascade=background --wait=false >/dev/null 2>&1; then
    say "已删 $n"
    DELETED=$((DELETED + 1))
  else
    say "删除失败 $n"
  fi
done < <(kubectl -n "$NS" get jobs -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null)
say "共删除 $DELETED 个作业"

head_ "6. 清孤儿 PodGroup / Pod / Workload"
[ -n "${ORPHAN_PG:-}" ] && kubectl -n "$NS" delete podgroup $ORPHAN_PG --ignore-not-found 2>&1 | tail -2
[ -n "${ORPHAN_POD:-}" ] && kubectl -n "$NS" delete pod $ORPHAN_POD --ignore-not-found --grace-period=1 2>&1 | tail -2
[ -n "${ORPHAN_WL:-}" ] && kubectl -n "$NS" delete workload $ORPHAN_WL --ignore-not-found 2>&1 | tail -2

head_ "7. 等被删作业的 Pod 收干净（最多 60s）"
# 只处理「宿主 Job 已经不在了」的 Pod：--keep 留下的作业一个都不能碰。
# 这些容器多是 `sleep`，SIGTERM 不响应，默认要等满 30s 优雅期；
# 演示前不值得等，第 2 次检查还剩下就直接 grace-period=1。
for i in $(seq 1 12); do
  livejobs=" $(kubectl -n "$NS" get jobs -o jsonpath='{.items[*].metadata.name}' 2>/dev/null) "
  doomed=""
  while read -r p; do
    [ -z "$p" ] && continue
    jn=$(kubectl -n "$NS" get pod "$p" -o jsonpath='{.metadata.labels.job-name}' 2>/dev/null)
    case "$livejobs" in
      *" ${jn:-__none__} "*) continue ;;   # 宿主作业还在（可能是 --keep 的），跳过
    esac
    doomed="$doomed $p"
  done < <(kubectl -n "$NS" get pods --no-headers 2>/dev/null | grep -v 'Completed\|Succeeded' | awk '{print $1}')
  doomed=$(printf '%s' "$doomed" | xargs 2>/dev/null || true)
  [ -z "$doomed" ] && { say "无残留 Pod（第 ${i} 次检查）"; break; }
  n=$(printf '%s' "$doomed" | wc -w)
  if [ "$i" -ge 2 ]; then
    say "还剩 $n 个残留 Pod，加快回收（grace-period=1）"
    for p in $doomed; do
      kubectl -n "$NS" delete pod "$p" --grace-period=1 --ignore-not-found >/dev/null 2>&1
    done
  else
    say "还剩 $n 个残留 Pod，等 5s…"
  fi
  sleep 5
done

# ---------------------------------------------------------------- TDM 收敛
if [ -n "$TDM_SET" ]; then
  head_ "8. TDM 窗口收敛到演示口径"
  if [ "$TDM_SET" = "off" ]; then
    body='{"enable":false,"selector":"'"$SELECTOR"'","restart":true}'
    say "关闭潮汐：摘节点标签 + 摘 tdm 插件"
  else
    start="${TDM_SET%-*}"; end="${TDM_SET#*-}"
    body='{"enable":true,"zone":"'"$ZONE"'","start":"'"$start"'","end":"'"$end"'","selector":"'"$SELECTOR"'","restart":true}'
    say "窗口设为 $start-$end（zone=$ZONE）"
  fi
  curl -s -m 120 -X POST "$API/api/tdm" -H 'Content-Type: application/json' -d "$body" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); print("ok=%s note=%s" % (d.get("ok"), d.get("note")))' 2>/dev/null \
    || say "（接口调用失败，检查 $API 是否在跑）"
fi

# ---------------------------------------------------------------- 复核
head_ "复核"
printf 'Job      : %s 个\n' "$(kubectl -n "$NS" get jobs --no-headers 2>/dev/null | wc -l)"
printf 'Pod      : %s 个\n' "$(kubectl -n "$NS" get pods --no-headers 2>/dev/null | wc -l)"
printf 'PodGroup : %s 个\n' "$(kubectl -n "$NS" get podgroup --no-headers 2>/dev/null | wc -l)"
printf 'Workload : %s 个\n' "$(kubectl -n "$NS" get workload --no-headers 2>/dev/null | wc -l)"
say ""
say "清场完成。演示建议从「队列与配额」页确认四条队列都是 0 张开始。"