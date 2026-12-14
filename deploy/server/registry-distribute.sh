#!/usr/bin/env bash
# 让 3 个 k3s 节点信任内网仓库：合并 registries.yaml + 重启正确的 systemd 单元
# 注意：server 节点单元是 k3s.service，agent 节点是 k3s-agent.service（踩过坑，见 docs/09 #20）
#
# 在 k3s-server 上执行：bash deploy/server/registry-distribute.sh
set -uo pipefail
REG=${REG:-172.31.11.166:5000}
WORKER_KEY=${WORKER_KEY:-/root/.ssh/worker.pem}
NODES=${NODES:-"local 172.31.11.164 172.31.11.165"}

remote() {  # remote <host> <cmd>
  local h=$1; shift
  if [ "$h" = "local" ]; then bash -c "$*"
  else ssh -i "$WORKER_KEY" -o StrictHostKeyChecking=no -o BatchMode=yes root@"$h" "$*"; fi
}

unit_of() {  # 该节点的 k3s 单元名
  local h=$1 u
  u=$(remote "$h" 'systemctl list-unit-files | grep -oE "^k3s-agent?\.service" | head -1')
  echo "${u%.service}"
}

for h in $NODES; do
  echo "=================== $h"
  remote "$h" 'hostname'
  remote "$h" 'python3 -c "import yaml" 2>/dev/null || apt-get install -y -qq python3-yaml >/dev/null 2>&1 || true'
  remote "$h" "cp -n /etc/rancher/k3s/registries.yaml /etc/rancher/k3s/registries.yaml.bak-\$(date +%Y%m%d-%H%M%S) 2>/dev/null; mkdir -p /etc/rancher/k3s"
  remote "$h" "REG='$REG' python3 - <<'PY'
import os, yaml
p = '/etc/rancher/k3s/registries.yaml'
reg = os.environ['REG']
cur = {}
if os.path.exists(p) and os.path.getsize(p):
    cur = yaml.safe_load(open(p)) or {}
mirrors = cur.get('mirrors') or {}
mirrors[reg] = {'endpoint': [f'http://{reg}']}   # 内网 HTTP，不用证书
cur['mirrors'] = mirrors
yaml.safe_dump(cur, open(p, 'w'), default_flow_style=False, sort_keys=True, allow_unicode=True)
print(open(p).read())
PY"
  u=$(unit_of "$h")
  echo "--- 重启 $u"
  remote "$h" "systemctl restart $u && sleep 5 && systemctl is-active $u"
done

echo
echo "=================== 等待集群恢复"
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
for i in $(seq 1 24); do
  ready=$(kubectl get nodes --no-headers 2>/dev/null | grep -c ' Ready ')
  echo "第 $i 次: Ready $ready/3"
  [ "$ready" = "3" ] && break
  sleep 5
done
kubectl get nodes --no-headers

echo
echo "=== 各节点 containerd 是否已加载该仓库"
for h in $NODES; do
  printf '%-16s ' "$h"
  remote "$h" 'ls /var/lib/rancher/k3s/agent/etc/containerd/certs.d | tr "\n" " "; echo'
done