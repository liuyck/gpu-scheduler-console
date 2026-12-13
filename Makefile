# 一键任务的薄封装；真正的逻辑在 scripts/ 里，方便脱离 make 直接用
SHELL := /bin/bash
VOLCANO_VERSION ?= v1.12.0
CONSOLE_ADDR ?= :8080

.PHONY: help up down demo status plugin backend backend-linux check test tdm-on tdm-close tdm-off clean

help:
	@grep -E '^[a-z-]+:' Makefile | cut -d: -f1 | sed 's/^/  make /'

up:            ## 起集群 + 装组件 + 启控制台
	bash scripts/up.sh

down:          ## 销毁集群（保留构建缓存）
	bash scripts/down.sh

demo:          ## 按 A~J 顺序演示
	bash scripts/demo.sh all

status:        ## 当前负载快照
	bash scripts/demo.sh status

plugin:        ## 构建带 zoneaware 的 volcano-scheduler 镜像
	VOLCANO_VERSION=$(VOLCANO_VERSION) bash scheduler-plugin/zoneaware/build.sh

backend:       ## 本机编译后端
	cd backend && CGO_ENABLED=0 go build -trimpath -o ../_build/console .

backend-linux: ## 编译 Linux 版后端（放到 Linux 机器上直接跑）
	cd backend && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ../_build/console-linux .

check:         ## 本地静态检查 + 端到端自测（不依赖集群/Docker）
	cd backend && go vet ./...
	cd backend && go build -o /dev/null ./...
	cd backend && go test ./... -v -run "TestLocal|TestExplain|TestNested|TestQuantity"

test:          ## 只跑后端全部测试（含 fake apiserver 端到端）
	cd backend && go test ./... -v

tdm-on:        ## TDM：按当前时刻借出一个 zone
	bash scripts/tdm.sh on

tdm-close:     ## TDM：模拟窗口关闭，观察驱逐
	bash scripts/tdm.sh close

tdm-off:       ## TDM：还原
	bash scripts/tdm.sh off

clean:
	rm -rf _build .run
	@echo "已删除 _build 与 .run（.build 里的 volcano 源码保留，删除它需重新 clone）"