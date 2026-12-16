#!/usr/bin/env bash
# 修好参数解析后重建、推新 tag、切回并验证权重真正生效
set -euo pipefail
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
REG=172.31.11.166:5000
cd /opt/gpu-scheduler-console

echo "==> 1 重建（Go 缓存已热，增量）"
nohup env GOFLAGS="-buildvcs=false -mod=mod" VOLCANO_SRC=/opt/gpu-scheduler-console/.build/volcano-v1.12.0 \
  bash scheduler-plugin/zoneaware/build.sh > /tmp/zoneaware-build2.log 2>&1 &
BP=$!
for i in $(seq 1 60); do
  pgrep -f 'go build ./cmd/scheduler' >/dev/null || pgrep -f 'docker build' >/dev/null || break
  sleep 10
done
wait $BP || true
tail -5 /tmp/zoneaware-build2.log
docker images | grep -i zoneaware

echo
echo "==> 2 打新 tag 并推送"
docker tag gpu-console/volcano-scheduler:v1.12.0-zoneaware "$REG/gpu-console/volcano-scheduler:v1.12.0-zoneaware2"
docker push "$REG/gpu-console/volcano-scheduler:v1.12.0-zoneaware2"

echo
echo "==> 3 把权重改成非默认值（70/30），验证参数解析真的生效"
sed -e 's/zoneaware.zoneWeight: "60"/zoneaware.zoneWeight: "100"/' \
    -e 's/zoneaware.networkWeight: "40"/zoneaware.networkWeight: "100"/' \
    .build/volcano-scheduler-zoneaware.conf > .build/volcano-scheduler-zoneaware.conf.new
mv .build/volcano-scheduler-zoneaware.conf.new .build/volcano-scheduler-zoneaware.conf
grep -A3 zoneaware .build/volcano-scheduler-zoneaware.conf
kubectl -n volcano-system create configmap volcano-scheduler-configmap \
  --from-file=volcano-scheduler.conf=.build/volcano-scheduler-zoneaware.conf \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

echo
echo "==> 4 切换镜像并重启"
kubectl -n volcano-system set image deploy/volcano-scheduler \
  volcano-scheduler="$REG/gpu-console/volcano-scheduler:v1.12.0-zoneaware2"
kubectl -n volcano-system rollout status deploy/volcano-scheduler --timeout=180s

echo
echo "==> 5 验证：日志里应出现 zoneWeight=100.0 networkWeight=100.0，且不再有 Could not parse"
sleep 12
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=400 | grep -i zoneaware | tail -6
echo "--- 还有解析告警吗:"
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=400 | grep -c "Could not parse argument" || true