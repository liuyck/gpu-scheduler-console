#!/usr/bin/env bash
# 构建带 zoneaware 插件的 volcano-scheduler 镜像。
#
# 为什么不能把插件做成独立模块 import 进去？
#   Volcano 的插件注册表（pkg/scheduler/plugins/factory.go 里的 RegisterPluginBuilder）
#   是编译期注册，而且 volcano 的 go.mod 依赖 k8s.io/kubernetes 的 staging 包
#   （k8s.io/api 等写成了 v0.0.0），在外部 module 里 import volcano 会解析失败。
#   所以业界通行做法就是：拿到对应版本的源码 → 把自己的插件塞进 pkg/scheduler/plugins/
#   → 打一个替换镜像。这也保证了插件和调度器 API 严格同版本。
#
# 产物：镜像 gpu-console/volcano-scheduler:<VOLCANO_VERSION>-zoneaware
#      （build.sh 只构建，加载进 kind 由 up.sh 负责）
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VOLCANO_VERSION="${VOLCANO_VERSION:-v1.12.0}"
SRC="${VOLCANO_SRC:-$ROOT/.build/volcano-$VOLCANO_VERSION}"
IMAGE="${IMAGE:-gpu-console/volcano-scheduler}"
TAG="${TAG:-$VOLCANO_VERSION-zoneaware}"
REPO="${VOLCANO_REPO:-https://github.com/volcano-sh/volcano}"

say() { printf '\033[1;36m==>\033[0m %s\n' "$*"; }

if [ ! -d "$SRC/.git" ]; then
  say "clone volcano $VOLCANO_VERSION → $SRC"
  mkdir -p "$(dirname "$SRC")"
  git clone --depth 1 --branch "$VOLCANO_VERSION" "$REPO" "$SRC"
else
  say "复用已有源码 $SRC"
fi

say "注入插件到 pkg/scheduler/plugins/zoneaware"
mkdir -p "$SRC/pkg/scheduler/plugins/zoneaware"
cp "$ROOT/scheduler-plugin/zoneaware/zoneaware.go" "$SRC/pkg/scheduler/plugins/zoneaware/zoneaware.go"

say "在 factory.go 注册插件（幂等，重复执行不会重复插入）"
python3 - "$SRC/pkg/scheduler/plugins/factory.go" <<'PY'
import re, sys
path = sys.argv[1]
src = open(path, encoding="utf-8").read()
if "plugins/zoneaware" in src:
    print("    already patched")
    sys.exit(0)

# 1) 在最后一个 plugins 包 import 之后插入我们的 import（保持字母序靠后不影响编译）
anchor = '\n\t"volcano.sh/volcano/pkg/scheduler/plugins/'
idx = src.rfind(anchor)
if idx < 0:
    sys.exit("factory.go 结构不符合预期：找不到 plugins import 段")
eol = src.find("\n", idx + 1)
line = '\n\tzoneaware "volcano.sh/volcano/pkg/scheduler/plugins/zoneaware"'
src = src[:eol] + line + src[eol:]

# 2) 在 func init() 里追加注册语句
m = re.search(r"func init\(\) \{", src)
if not m:
    sys.exit("factory.go 结构不符合预期：找不到 func init()")
end = src.find("\n}", m.end())
src = src[:end + 1] + "\tframework.RegisterPluginBuilder(zoneaware.PluginName, zoneaware.New)\n" + src[end + 1:]
open(path, "w", encoding="utf-8").write(src)
print("    patched import + RegisterPluginBuilder")
PY

say "编译 volcano-scheduler（go build ./cmd/scheduler）"
mkdir -p "$ROOT/_build"
( cd "$SRC" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o "$ROOT/_build/volcano-scheduler" ./cmd/scheduler )
say "二进制：$ROOT/_build/volcano-scheduler（$(du -h "$ROOT/_build/volcano-scheduler" | cut -f1)）"

say "构建镜像 $IMAGE:$TAG"
docker build -q \
  --build-arg VOLCANO_VERSION="$VOLCANO_VERSION" \
  -t "$IMAGE:$TAG" \
  -f "$ROOT/scheduler-plugin/zoneaware/Dockerfile" "$ROOT/_build" >/dev/null
say "完成：$IMAGE:$TAG（up.sh 会 kind load 进集群）"