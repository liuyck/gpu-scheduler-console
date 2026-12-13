# 在官方 scheduler 镜像上只替换二进制，避免自己维护 Dockerfile 依赖链
ARG VOLCANO_VERSION=v1.12.0
FROM volcanosh/vc-scheduler:${VOLCANO_VERSION}

# 用 v1.12.0 源码 + zoneaware 插件编译出的 scheduler，直接覆盖原二进制。
# 官方 entrypoint 是 /vc-scheduler，所以文件名必须一致。
COPY volcano-scheduler /vc-scheduler