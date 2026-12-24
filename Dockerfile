FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-w -s" -o /out/talos-server ./cmd/server && \
    mkdir -p /out/agents && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-w -s" -o /out/agents/talos-agent-linux-amd64 ./cmd/agent && \
    CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-w -s" -o /out/agents/talos-agent-linux-arm64 ./cmd/agent

FROM alpine:latest AS prod

ENV TZ=Asia/Shanghai
WORKDIR /opt/talos
COPY --from=builder /out/talos-server /opt/talos/talos-server
COPY --from=builder /out/agents /opt/talos/agents
RUN mkdir -p /opt/talos/data /etc/talos

EXPOSE 50050 50052
CMD ["/opt/talos/talos-server", "run", "-cd", "/etc/talos"]
