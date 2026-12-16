FROM golang:1.23-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOOS=linux
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN go build -trimpath -ldflags="-s -w" -o /fake-gpu .

FROM gcr.io/distroless/static:nonroot
# 显式 --chmod：从 Windows/挂载盘 COPY 进来的二进制可能没有执行位，容器会报
# `exec: "/fake-gpu": permission denied`（本轮在云上就踩过）。
COPY --chmod=755 --from=build /fake-gpu /fake-gpu
ENTRYPOINT ["/fake-gpu"]