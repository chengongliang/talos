PROJECTNAME := Talos
GOFILES := $(shell find . -name "*.go" -type f -not -path "./vendor/*")
GOFMT ?= gofmt -s

all: help

## proto: generate protobuf and gRPC Go files
proto:
	@echo "  >  Generating proto files..."
	@PATH="$$(go env GOPATH)/bin:$$PATH" protoc --go_out=. --go-grpc_out=. --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative internal/proto/talos.proto

## fmt: format go files
fmt:
	$(GOFMT) -w $(GOFILES)

## fmt-check: check go formatting
fmt-check:
	@diff=$$($(GOFMT) -d $(GOFILES)); \
	if [ -n "$$diff" ]; then \
		echo "Please run 'make fmt' and commit the result:"; \
		echo "$${diff}"; \
		exit 1; \
	fi

## vet: run go vet
vet:
	@go vet ./...

## test: run all unit and e2e tests with race detector
test:
	@go test -v -race ./...

## smoke-test: run local end-to-end demo smoke test
smoke-test:
	@./scripts/smoke-test.sh --auto

## build: build local binaries into ./build
build: clean
	@mkdir -p build
	@echo "  >  Building talos-agent..."
	@CGO_ENABLED=0 go build -o build/talos-agent ./cmd/agent
	@echo "  >  Building talos-server..."
	@CGO_ENABLED=0 go build -o build/talos-server ./cmd/server

## build-linux: build static linux binaries into ./build
build-linux: clean
	@mkdir -p build build/agents
	@echo "  >  Building static linux talos-agent (amd64 & arm64)..."
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-w -s" -o build/agents/talos-agent-linux-amd64 ./cmd/agent
	@CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-w -s" -o build/agents/talos-agent-linux-arm64 ./cmd/agent
	@cp build/agents/talos-agent-linux-amd64 build/talos-agent
	@echo "  >  Building static linux talos-server..."
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-w -s" -o build/talos-server ./cmd/server

## build-agents: build static linux talos-agent binaries (amd64 & arm64) for server bundling
build-agents:
	@mkdir -p build/agents
	@echo "  >  Building static linux talos-agent (amd64 & arm64)..."
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-w -s" -o build/agents/talos-agent-linux-amd64 ./cmd/agent
	@CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-w -s" -o build/agents/talos-agent-linux-arm64 ./cmd/agent

## build-windows: build windows agent binary into ./build
build-windows: clean
	@mkdir -p build
	@echo "  >  Building windows talos-agent.exe..."
	@CGO_ENABLED=0 GOOS=windows go build -ldflags "-w -s" -o build/talos-agent.exe ./cmd/agent

## run-server: run server using ./server.toml
run-server:
	@go run ./cmd/server run -cd .

## run-agent: run agent using ./agent.toml
run-agent:
	@go run ./cmd/agent run -cd .

## clean: clean build output
clean:
	@rm -rf ./build/*

.PHONY: all proto fmt fmt-check vet test smoke-test build build-linux build-windows run-server run-agent clean help

help: Makefile
	@echo
	@echo " Choose a command to run in $(PROJECTNAME):"
	@sed -n 's/^##/ >/p' $< | column -t -s ':' | sed -e 's/^/ /'
	@echo
