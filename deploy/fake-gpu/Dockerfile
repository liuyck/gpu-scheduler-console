FROM golang:1.23-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOOS=linux
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN go build -trimpath -ldflags="-s -w" -o /fake-gpu .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /fake-gpu /fake-gpu
ENTRYPOINT ["/fake-gpu"]