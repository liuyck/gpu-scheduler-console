#!/usr/bin/env bash
# 在 k3s-server 上部署私有镜像仓库（registry:2，内网 HTTP，无鉴权）
# 监听：172.31.11.166:5000（VPC 内网，供 k3s 节点拉取）+ 127.0.0.1:5000（本机 docker push）
# 数据目录：/opt/registry/data（不要手工删）
# 幂等：重复执行 = 重建容器 + 保留数据
set -euo pipefail
log() { printf '\n==> %s\n' "$*"; }

REG_HOST_IP=${REG_HOST_IP:-172.31.11.166}
REG_PORT=${REG_PORT:-5000}
REG_DIR=${REG_DIR:-/opt/registry}
REG="${REG_HOST_IP}:${REG_PORT}"

log "1/5 数据目录"
mkdir -p "$REG_DIR/data"
df -h "$REG_DIR" | tail -1

log "2/5 启动 registry:2（无鉴权 / 无 TLS，只监听内网与回环）"
docker rm -f registry >/dev/null 2>&1 || true
docker run -d --name registry --restart always \
  -p "${REG_HOST_IP}:${REG_PORT}:5000" \
  -p "127.0.0.1:${REG_PORT}:5000" \
  -v "$REG_DIR/data:/var/lib/registry" \
  -e REGISTRY_HTTP_ADDR=0.0.0.0:5000 \
  -e REGISTRY_STORAGE_DELETE_ENABLED=true \
  --log-opt max-size=20m --log-opt max-file=3 \
  registry:2 >/dev/null
sleep 3
docker ps --filter name=registry --format '{{.Names}}  {{.Status}}  {{.Ports}}'

log "3/5 本机 docker 信任该仓库（insecure-registries）"
python3 - <<'PY'
import json, os
p = '/etc/docker/daemon.json'
cur = json.load(open(p)) if os.path.exists(p) and os.path.getsize(p) else {}
incs = set(cur.get('insecure-registries', []))
incs.update(['172.31.11.166:5000', '127.0.0.1:5000'])
cur['insecure-registries'] = sorted(incs)
json.dump(cur, open(p, 'w'), indent=2, ensure_ascii=False)
print(json.dumps(cur, indent=2, ensure_ascii=False))
PY
systemctl restart docker
sleep 4
iptables -S FORWARD | head -1        # 必须仍是 ACCEPT，否则 k3s Pod 网络会断
docker info --format 'insecure: {{range .RegistryConfig.IndexConfigs}}{{.Name}} {{end}}'

log "4/5 冒烟 push（busybox 打标签后推上去，只推一次）"
docker image inspect "$REG/gpu-console/smoke:v1" >/dev/null 2>&1 || docker tag busybox:1.36 "$REG/gpu-console/smoke:v1"
docker push "$REG/gpu-console/smoke:v1"

log "5/5 v2 API 校验"
echo -n "GET /v2/   -> "; curl -s -o /dev/null -w '%{http_code}\n' "http://$REG/v2/"
echo -n "catalog    -> "; curl -s "http://$REG/v2/_catalog?n=50"; echo
echo -n "tags       -> "; curl -s "http://$REG/v2/gpu-console/smoke/tags/list"; echo
du -sh "$REG_DIR/data"