# AGENTS.md

Guidelines for coding agents working in the `Talos` repository.

## Project Overview

- **Module name**: `module Talos` (capital `T` in `go.mod` — keep all internal imports as `Talos/...`).
- **Go version & build model**: Go `1.24+`, pure Go with `CGO_ENABLED=0` static compilation for both `talos-server` (`./cmd/server`) and `talos-agent` (`./cmd/agent`). Do not introduce CGO dependencies.
- **Core architecture**:
  - `talos-agent` initiates an outbound persistent bidirectional gRPC stream (`AgentChannel.Connect`) to `talos-server`, carrying node registration, periodic system load/health metrics (`gopsutil/v3`), live `stdout`/`stderr` task streaming, service self-healing snapshots, log queries, and file sync responses.
  - `talos-server` exposes RESTful JSON APIs, Server-Sent Events (SSE) streams (`/api/v1/tasks/{id}/stream`, `/api/v1/events/stream`), an HTTP JSON-RPC 2.0 MCP server (`/mcp`), and an OpenAI-compatible AI diagnostics client (`/api/v1/ai/chat`).

## Common Commands

```bash
# Regenerate protobuf/gRPC files after modifying internal/proto/talos.proto
# Requires protoc-gen-go and protoc-gen-go-grpc installed under $(go env GOPATH)/bin
make proto

# Format check, static analysis, and full race-enabled tests (no test cache)
make fmt-check
go vet ./...
go test -count=1 -v -race ./...

# Build static Linux binaries (build/talos-agent, build/talos-server)
make build-linux

# Run end-to-end local smoke test (spins up isolated server + agent in /tmp)
make smoke-test

# Inspect OTA Agent rolling upgrade & binary SHA-256 verification CLI options
python3 scripts/rollout-agents.py --help
```

## Package Boundaries & Dependency Rules

Keep package dependencies acyclic:

- `cmd/agent` and `cmd/server`: CLI flag parsing (`flag`), config loading, and `SIGINT`/`SIGTERM` lifecycle wiring only.
- `conf`: Viper-based configuration with strict precedence: `defaults < TOML file < env (TALOS_AGENT_* / TALOS_SERVER_*) < explicit CLI flags`.
- `internal/proto`: Generated protobuf definitions (`talospb`). Never hand-edit `.pb.go` files.
- `internal/pkg/{executor,logtail,logclean,notifier,tz}`: Reusable low-level packages. Must not import `internal/agent` or `internal/server`. `internal/pkg/tz` embeds `time/tzdata` to enforce `Asia/Shanghai (UTC+8)` across process runtime and MySQL DSNs without CGO.
- `internal/agent`: Collector, supervisor, gRPC stream client, and optional loopback-only read-only status endpoint (`local_api.go`).
- `internal/server/store`: GORM models (`models.go`) and repository (`repo.go`) supporting MySQL and pure-Go SQLite (`github.com/glebarez/sqlite`).
- `internal/server/ai` and `internal/server/api`: Must **never** import `Talos/internal/server`. Interact with `SessionHub` strictly through interfaces (`ai.Backend`, `api.HubService`) and shared data types in `internal/server/store`.

## Engineering Invariants & Pitfalls to Avoid

1. **Never call `os.Chdir`**: Mutating process-wide working directory breaks concurrent checks. Always pass `exec.Cmd.Dir` or use absolute file paths.
2. **Serialize gRPC stream writes**: `grpc.ServerStream.Send` and `grpc.ClientStream.Send` are not concurrency-safe. Always send through a dedicated mutex (`sendMu`) as done in `agent.StreamClient` and `server.agentSession`.
3. **Command execution safety & process cleanup**:
   - Execute commands via `internal/pkg/executor.StreamExecutor` (`Setpgid: true`, `SIGTERM` followed by `SIGKILL` cleanup on context cancellation/timeout, `cmd.Wait()` called exactly once after pipe readers finish).
   - Remote command dispatch and AI tools must run `CommandGuard.Validate` (and `ValidateReadOnly` when `ai.read_only_mode = true`) and record entries in `audit_logs`.
4. **File & log access boundaries**:
   - Log monitoring must go through `logtail.CursorManager` (inode + byte offset) so historical error lines do not trigger infinite restart loops.
   - Remote log reading must pass `logtail.ValidateReadablePath`; log directory cleanup must pass `logclean.ValidateCleanDir` and use `os.Remove` on regular files only.
5. **GORM & SQL safety**:
   - Never interpolate user strings into SQL clauses. Use `?` placeholders and explicit column allowlists (e.g., `allowedServiceSearchCols`).
   - Run `.Count(&total)` before applying `.Limit()` / `.Offset()`.
   - When adding model fields with acronyms GORM does not treat as initialisms (`AI`, `FD`, `OOM`, `MB`, etc.), always specify explicit `gorm:"column:..."` tags to match JSON names and SQL queries.
   - Keep SQLite configured with `SetMaxOpenConns(1)` and `WAL` + `busy_timeout=5000` in `store.Open` to avoid write contention during `-race` tests.
6. **Agent network posture**: Do not expose unauthenticated remote-execution listeners on the Agent. Optional `local_api_addr` must remain read-only (`GET /healthz`, `GET /status`) and default to `127.0.0.1:50051`.
7. **Test isolation**: Always use `t.TempDir()` for temporary scripts, log files, and SQLite databases in tests (the workspace itself may reside on a mounted filesystem whose permission semantics differ from `/tmp`).
8. **MySQL & Config defaults**: Keep `defaultServerConf().Database.DSN` empty (`""`) so configs specifying `driver = "mysql"` without explicit `dsn` cleanly build a TCP DSN (with `Asia/Shanghai` via `tz.EnsureMySQLDSNUTC8`); `store.Open` falls back SQLite empty `DSN` to `"data/talos.db"`.
9. **Service owner privilege resolution**: Always resolve `Service.Owner` via `user.Lookup` (`supervisor.resolveRunAsUser`) before setting `ExecuteOptions.RunAsUser`, so non-OS human maintainer display names act strictly as alert/UI metadata and do not break command execution.
10. **Self-healing alert deduplication**: Keep `EXHAUSTED`/`DOWN` deduplicated per outage cycle on both `Supervisor` (`exhaustedReported`/`downReported`, reset on recovery) and `SessionHub` (`healState`, as a server-side safeguard).
11. **Agent OTA self-upgrade safety**: When dispatching Agent self-upgrades over remote tasks (see `scripts/rollout-agents.py` and `docs/agent-upgrade.md`), discover the binary via `/proc/$PPID/exe` (stripping ` (deleted)`), download to a temporary file with `curl -o` + `sha256sum -c` (never `curl | sh`, blocked by `CommandGuard`), and run stop/swap/start inside an independent transient systemd unit via `systemd-run --unit=...` (omit `--no-block` for CentOS 7 `systemd 219` compatibility).
