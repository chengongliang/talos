FROM golang:1.24-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags "-w -s" -o /out/talos-server ./cmd/server

FROM alpine:latest AS prod

ENV TZ=Asia/Shanghai
WORKDIR /opt/talos
COPY --from=builder /out/talos-server /opt/talos/talos-server
RUN mkdir -p /opt/talos/data /etc/talos

EXPOSE 50050 50052
CMD ["/opt/talos/talos-server", "run", "-cd", "/etc/talos"]
