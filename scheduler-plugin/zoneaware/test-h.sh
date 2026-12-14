#!/usr/bin/env bash
# 模块 H 验证：zoneaware 打分是否真的改变放置结果
# 节点拓扑：k3s-server=az1/rdma  work01=az1/tcp  work02=az2/rdma
# 期望：偏好 az1+rdma 的任务全落 k3s-server；偏好 az2+rdma 的全落 work02
set -uo pipefail
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
REG=172.31.11.166:5000
NS=gpu-pool

echo "=== 0 先看空闲卡"
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" alloc="}{.status.allocatable.nvidia\.com/gpu}{" zone="}{.metadata.labels.topology\.zone}{" net="}{.metadata.labels.network\.class}{"\n"}{end}'
echo

cat <<EOF | kubectl apply -f -
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: h-pin-az1
  namespace: $NS
spec:
  minAvailable: 1
  schedulerName: volcano
  queue: dept-a
  tasks:
    - name: probe
      replicas: 2
      template:
        metadata:
          annotations:
            scheduler.zoneaware.volcano.sh/preferred-zone: az1
            scheduler.zoneaware.volcano.sh/preferred-network: rdma
        spec:
          schedulerName: volcano
          restartPolicy: OnFailure
          containers:
            - name: c
              image: ${REG}/gpu-console/smoke:v1
              command: ["sh", "-c", "sleep 3600"]
              resources:
                limits:
                  nvidia.com/gpu: 1
---
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: h-pin-az2
  namespace: $NS
spec:
  minAvailable: 1
  schedulerName: volcano
  queue: dept-b
  tasks:
    - name: probe
      replicas: 2
      template:
        metadata:
          annotations:
            scheduler.zoneaware.volcano.sh/preferred-zone: az2
            scheduler.zoneaware.volcano.sh/preferred-network: rdma
        spec:
          schedulerName: volcano
          restartPolicy: OnFailure
          containers:
            - name: c
              image: ${REG}/gpu-console/smoke:v1
              command: ["sh", "-c", "sleep 3600"]
              resources:
                limits:
                  nvidia.com/gpu: 1
EOF

echo "=== 1 等 20 秒看落点"
sleep 20
kubectl -n $NS get pods -o custom-columns='POD:.metadata.name,STATUS:.status.phase,NODE:.spec.nodeName' | grep -E 'POD|h-pin' || true

echo
echo "=== 2 每个 Pod 实际落点与节点 zone/network 对照"
for p in $(kubectl -n $NS get pods -l volcano.sh/job-name=h-pin-az1 -o name 2>/dev/null); do
  n=$(kubectl -n $NS get $p -o jsonpath='{.spec.nodeName}')
  z=$(kubectl get node $n -o jsonpath='{.metadata.labels.topology\.zone}')
  net=$(kubectl get node $n -o jsonpath='{.metadata.labels.network\.class}')
  echo "$p -> $n (zone=$z net=$net)"
done
for p in $(kubectl -n $NS get pods -l volcano.sh/job-name=h-pin-az2 -o name 2>/dev/null); do
  n=$(kubectl -n $NS get $p -o jsonpath='{.spec.nodeName}')
  z=$(kubectl get node $n -o jsonpath='{.metadata.labels.topology\.zone}')
  net=$(kubectl get node $n -o jsonpath='{.metadata.labels.network\.class}')
  echo "$p -> $n (zone=$z net=$net)"
done

echo
echo "=== 3 调度器日志里的打分痕迹"
kubectl -n volcano-system logs deploy/volcano-scheduler --tail=600 | grep -E "zoneaware: task" | tail -8 || echo "(无 zoneaware 放置日志)"