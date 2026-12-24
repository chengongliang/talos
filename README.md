# Talos 2.0

轻量级全量资产节点监控、服务自愈与 AI 智能运维平台（纯 Go 零 CGO 静态编译）。

---

## 系统架构

```mermaid
flowchart TB
    subgraph Callers["接入端与 AI 智能体"]
        CLI["运维人员 / Web / CLI"]
        ExtAI["外部 AI Agent (Claude / Cursor / Dify)"]
        LLM["OpenAI 兼容大模型 API"]
    end

    subgraph Server["Talos Server (:50050 HTTP/SSE/MCP, :50052 gRPC)"]
        API["RESTful API & SSE 实时流 (/api/v1)"]
        MCP["MCP Server & AI Tools (/mcp, /api/v1/ai)"]
        Diag["LLM 自然语言运维 & 故障根因诊断"]
        Hub["SessionHub & 发布订阅总线"]
        Guard["API Key 鉴权 / 高危命令拦截 / 审计"]
        Alert["告警引擎 (Webhook / 钉钉·邮件网关 / 防重去重)"]
        DB[("SQLite / MySQL (GORM, UTC+8)")]
    end

    subgraph Agents["全量资产节点 (Talos Agent)"]
        Stream["gRPC 双向流客户端 (Token 鉴权 + 断线重连 + 离线缓冲)"]
        Exec["流式命令执行器 (Setpgid 进程组 + 按行管道 + 降权)"]
        Sup["多元自愈引擎 (进程/端口/HTTP/Systemd/Docker/增量日志)"]
        Col["主机资产与负载采集器 (gopsutil 零 CGO)"]
    end

    CLI -->|"HTTP / SSE"| API
    ExtAI -->|"MCP JSON-RPC 2.0"| MCP
    Diag <-->|"Chat Completions"| LLM
    API --> Guard
    MCP --> Guard
    Guard --> Hub
    Diag --> Guard
    Hub <--> DB
    Hub --> Alert
    Stream <==>|"gRPC Bi-directional Stream"| Hub
    Stream --> Exec
    Stream --> Sup
    Col --> Stream
    Sup --> Exec
```

---

## 核心特性

1. **gRPC 双向长连接流（天然穿透 NAT 与防火墙）**
   - Agent 启动后携带 `auth_token` 主动连接 Server 的 `AgentChannel.Connect`，无需在资产节点暴露公网控制端口（可选在 `127.0.0.1:50051` 开启本地只读诊断接口）。
   - 断网后按指数退避（1s ~ 30s 带抖动）自动重连，断网期间发生的自愈事件在本地环形缓冲队列缓存，恢复后自动补传。
2. **Agent 执行信息毫秒级实时回传（SSE）**
   - 远程运维命令与服务自愈脚本的 `stdout`/`stderr` 通过管道逐行实时推至 Server，调用方可通过 SSE 接口 `GET /api/v1/tasks/{id}/stream` 实时观看输出直至收到退出码；同时支持 `GET /api/v1/events/stream` 订阅全网节点上下线、高负载告警与自愈动态。
3. **资产自动发现与主机隐性负载监控**
   - Agent 上线自动注册主机名、全网卡 IP、OS/内核版本、CPU 型号与核数、内存/磁盘规格及本机 TCP/UDP 监听端口映射。
   - 周期采集 CPU、Load1/5/15、内存/Swap、磁盘容量及 **Inode 使用率**、网络吞吐（Rx/Tx Bps）、**FD 句柄数**、**TCP 连接状态（`ESTABLISHED`/`TIME_WAIT`/`CLOSE_WAIT`）**、**僵尸进程数** 与 **内核 OOM Killer 事件增量**；支持连续超限告警与恢复通知。
4. **多元服务探活、增量日志游标与故障现场快照**
   - 支持 `process`、`port`（TCP 端口）、`http`（状态码 + JSONPath 断言）、`systemd`、`docker`、`script` 六种基础或组合探活。
   - 日志关键字监控采用 **`Inode + Offset` 增量游标**并自动识别 Logrotate 轮转，杜绝历史错误日志引发无限重启；内置系统敏感目录保护的安全日志清理器。
   - 触发自愈重启前自动捕获最近 50 行日志与当时主机负载快照一并上报，并按指数退避控制重启节奏。
5. **AI 远程调用与自动根因诊断**
   - 原生实现 **MCP Server**（`POST /mcp`，JSON-RPC 2.0）及 HTTP Tool Calling 接口（`/api/v1/ai/tools`、`/api/v1/ai/call`），供外部 AI Agent 安全接入。
   - 内置 **OpenAI 兼容大模型客户端**（`/api/v1/ai/chat`），支持多轮 Tool-Calling 自然语言排障，以及在服务宕机/自愈失败时异步生成中文根因分析写入 `heal_events.ai_diagnosis`。
6. **统一告警降噪与全平台 UTC+8 时区**
   - 告警通知统一由 Server 集中发送，同时支持原生 Webhook（飞书 / 钉钉 / 企业微信）以及内部消息网关（`/dingtalk` Markdown + `/mail` HTML），默认按服务冷却窗口与周期内 `EXHAUSTED`/`DOWN` 单次防重，并可附加 8 秒内生成的 AI 根因诊断；提供 `POST /api/v1/alerts/test` 一键测试通道连通性。
   - 通过 [internal/pkg/tz](internal/pkg/tz/tz.go) 与内嵌 `time/tzdata` 统一 Server/Agent、日志、MySQL DSN 与容器运行的 `Asia/Shanghai (UTC+8)` 时区。
7. **全链路安全护栏与审计**
   - 内置 `CommandGuard` 高危命令正则黑名单拦截（如 `rm -rf /`、`mkfs`、写块设备、反弹 Shell 等）；AI 默认运行在 `read_only_mode=true` 只读诊断白名单下；支持敏感路径（`/etc/shadow`、私钥）读取拦截、可配置运行用户降权，以及全量写入 `audit_logs`。

---

## 目录结构

```text
talos/
├── cmd/
│   ├── agent/agent.go              # Agent CLI 入口与信号优雅退出
│   └── server/server.go            # Server CLI 入口与信号优雅退出
├── conf/
│   ├── conf.go                     # 配置加载 (默认值 < TOML < 环境变量 < CLI 参数)
│   └── conf_test.go
├── docs/
│   ├── agent-upgrade.md            # 全网 Agent OTA 滚动升级指南
│   └── local-testing.md            # 本地分步实操测试用例指南
├── scripts/
│   ├── rollout-agents.py           # 基于 Server 任务总线的批量 OTA 升级与指纹核验工具
│   └── smoke-test.sh               # 端到端一键自动化冒烟测试脚本
├── internal/
│   ├── proto/                      # talos.proto 与生成的 gRPC 代码
│   ├── pkg/
│   │   ├── executor/               # 流式安全命令执行器与 CommandGuard 风控
│   │   ├── logtail/                # Inode+Offset 增量游标与安全反向 Tail
│   │   ├── logclean/               # 带系统目录保护的日志清理器
│   │   ├── notifier/               # Webhook (飞书/钉钉/企微) + /dingtalk & /mail 网关通知器
│   │   └── tz/                     # 内嵌 tzdata 的统一 Asia/Shanghai (UTC+8) 时区与 MySQL DSN 工具
│   ├── agent/                      # 资产/负载采集、多元自愈引擎、流客户端、本地只读状态接口
│   └── server/
│       ├── server.go               # Server 主控编排
│       ├── hub.go                  # 会话中心、SSE 实时广播、指标告警引擎
│       ├── e2e_test.go             # 全流程端到端集成测试
│       ├── store/                  # GORM 模型、参数化查询与绑定事务
│       ├── api/                    # /api/v1 RESTful 路由与 SSE 流处理器
│       └── ai/                     # MCP Server、7 项标准运维 Tool 与 OpenAI 兼容客户端
├── agent.toml                      # Agent 示例配置
├── server.toml                     # Server 示例配置
├── Dockerfile                      # Server 多阶段静态构建镜像
├── LICENSE                         # Apache-2.0 开源许可证
├── Makefile                        # 构建、Proto 生成、测试与冒烟命令
└── talos-agent.service             # Systemd 服务单元示例
```

---

## 快速开始与本地验证

前置要求：Go 1.24+（仅构建或运行单元测试无其他外部依赖；冒烟测试脚本依赖 `curl`，可选 `jq` 或 `python3`）。

```bash
# 1. 运行全量单元测试与竞态检测 (-race)
make test

# 2. 运行端到端一键冒烟演示（自动在临时目录拉起 Server/Agent 并校验全部 6 组用例）
make smoke-test

# 3. 编译静态 Linux 二进制文件 (输出至 build/talos-agent 和 build/talos-server)
make build-linux

# 4. 本地开发直接启动（默认使用根目录 server.toml / agent.toml 与 ./data/talos.db）
make run-server
make run-agent
```

更多分步手工命令与预期效果示例请参考 [docs/local-testing.md](docs/local-testing.md)。

---

## 配置说明

配置加载严格遵循优先级：**默认值 < TOML 配置文件 < 环境变量 < 命令行参数**。

- **命令行参数**：
  - `talos-server run -cd /etc/talos`（或 `-c /path/server.toml`、`-http`、`-grpc`、`-token`、`-api-key`）
  - `talos-agent run -cd /etc/talos`（或 `-c /path/agent.toml`、`-server`、`-local`、`-node-id`、`-state-dir`、`-token`）
- **环境变量前缀**：
  - Server 支持 `TALOS_SERVER_*`（例如 `TALOS_SERVER_SECURITY_API_KEY`、`TALOS_SERVER_DATABASE_DRIVER`）
  - Agent 支持 `TALOS_AGENT_*`（例如 `TALOS_AGENT_SERVER_ADDR`、`TALOS_AGENT_COLLECT_INTERVAL_SEC`）

### `server.toml` 关键配置段

```toml
http_addr = "0.0.0.0:50050"
grpc_addr = "0.0.0.0:50052"
node_offline_timeout_sec = 45

[database]
driver = "sqlite"          # sqlite (零外部依赖) 或 mysql
dsn = "./data/talos.db"    # sqlite 文件路径；若为 mysql，建议保持 dsn = "" 由下方 host/port/user/password/db 自动拼接（自动追加 UTC+8）
host = "127.0.0.1"
port = 3306
user = "root"
password = ""
db = "talos"
retention_days = 7         # 时序负载指标保留天数（每小时自动清理）

[security]
auth_token = "change-me-cluster-token" # Agent-Server 双向流共享密钥
api_key = "change-me-api-key"          # HTTP/SSE/MCP 鉴权密钥（为空时不校验）
blocked_cmd_patterns = []              # 额外追加的高危命令正则表达式

[metrics_alert]
enabled = true
cpu_threshold = 90
mem_threshold = 90
disk_threshold = 90
inode_threshold = 90
consecutive_count = 3          # 连续 N 次采样超阈值触发告警
hysteresis_percent = 5         # 迟滞回差百分比（如阈值 90%、回差 5% 时需降至 <= 85% 才开始计入恢复）
recovery_consecutive_count = 3 # 连续 M 次采样低于恢复线后发送恢复通知
oom_alert_enabled = true       # 是否对内核 OOM Killer 事件发送告警

[alert]
enabled = false
webhook_url = ""           # 自动适配飞书、钉钉、企业微信或通用 Webhook JSON
dingtalk_api = ""          # 消息网关钉钉地址，如 http://alert-gateway.example.com:9001/dingtalk
dingtalk_token = ""        # 钉钉网关请求头 token
dingtalk_robot = ""        # 钉钉机器人名称，如 test / ops
mail_api = ""              # 邮件网关地址，如 http://alert-gateway.example.com:9001/mail
mail_token = ""            # 邮件网关请求头 token
mail_sender = "talos"
maintain_recipient = "devops@example.com"
suppress_seconds = 300

[ai]
enabled = true
base_url = "https://api.openai.com/v1" # 支持任意 OpenAI 兼容接口（如 DeepSeek、Qwen 等）
api_key = ""
model = "gpt-4o-mini"
timeout_sec = 45
read_only_mode = true                  # true 时仅允许只读诊断命令，拦截任何变更操作
auto_diagnose_on_alert = false         # true 时故障自愈事件异步生成 AI 根因建议
```

> 切换为 MySQL 时，将 `[database]` 的 `driver` 改为 `"mysql"` 并清空 `dsn`（或直接填写完整 MySQL DSN），填写 `host`、`port`、`user`、`password`、`db`，Server 启动时会自动通过 GORM `AutoMigrate` 建表和迁移字段。

---

## API 与接口速查

除 `GET /healthz` 与 `GET /ping` 健康探针外，开启 `security.api_key` 后所有请求需附带以下任一凭证：
- Header：`X-API-Key: <key>` 或 `Authorization: Bearer <key>`
- Query：`?api_key=<key>`（适用于浏览器 `EventSource` SSE 或部分 MCP 客户端）

### 1. 节点、负载监控与远程排障
| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /api/v1/nodes` | 分页列表（支持 `online_only=true`、`keyword`、`label_key`、`label_value`） |
| `GET /api/v1/nodes/{id}` | 获取节点完整硬件规格、磁盘、监听端口映射与最新负载 |
| `GET /api/v1/nodes/{id}/metrics` | 查询时序负载趋势（参数 `minutes=60`、`limit=200`） |
| `POST /api/v1/nodes/{id}/control` | 下发维护模式切换 `maintain_mode`、修改采集间隔、立即巡检或重启指定服务 |
| `PUT /api/v1/nodes/{id}/metrics-alert` | 启停单节点主机指标告警（`{"enabled": true|false}`，在线/离线节点均支持，实时生效并持久化） |
| `POST /api/v1/nodes/{id}/logs` | 安全远程读取节点日志尾部 N 行与关键字匹配（拦截敏感文件） |
| `POST /api/v1/nodes/{id}/files` | 原子分发配置或脚本（支持明文/Base64、SHA256 校验、旧文件备份与 `post_cmd`） |
| `POST /api/v1/nodes/{id}/discover-services` | 只读采集在线节点运行中的 Systemd / Docker / TCP 监听进程，智能去重分类并比对已有规则返回一键监控建议 |
| `POST /api/v1/nodes/{id}/quick-monitor` | 批量将发现项创建为自愈策略并绑定当前节点（或追加绑定已有策略），一次性热同步至在线 Agent |
| `GET /api/v1/agents/install-info` | 查询 Agent 版本、内置多架构二进制 SHA-256 及默认接入地址（仅在开启 `security.api_key` 时返回 `auth_token`） |
| `GET /api/v1/agents/install.sh` | 公开无密钥端点，动态渲染 Linux 一键安装脚本（支持 `--server`、`--download-base`、`--token`、`--insecure`、`--force` 等） |
| `GET /api/v1/agents/download` | 公开无密钥端点，按 `arch=amd64\|arm64` 直发静态编译 `talos-agent` 二进制（传 `checksum=1` 返回 SHA-256） |

### 2. 服务监控与自愈策略
| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /api/v1/services` | 分页查询监控服务列表（支持安全字段筛选 `search_field=name|env|owner|check_type` 与启停筛选 `enabled=true|false`） |
| `POST /api/v1/services` | 创建监控策略（`enabled` 可选，默认 `true`） |
| `PUT /api/v1/services/{id}` | 更新监控策略并实时同步至所有绑定节点（未传 `enabled` 时保留原启停状态） |
| `PUT /api/v1/services/{id}/enabled` | 启停指定服务的监控与自愈（`{"enabled": true|false}`），保留绑定关系并实时热同步在线节点 |
| `DELETE /api/v1/services/{id}` | 删除监控策略及绑定并通知节点刷新 |
| `GET /api/v1/services/{id}/bindings` | 查询绑定节点列表 |
| `PUT /api/v1/services/{id}/bindings` | 全量事务替换绑定节点列表（支持部分或全部解绑并立即推送变更） |

**核心 `Service` 字段参考**：
- `enabled`：监控启停开关（默认 `true`）；设为 `false` 后保留策略配置与节点绑定，但 Server 会立即从在线 Agent 的下发列表中移除该服务，停止巡检、自愈与告警并清空旧的告警防重状态；重新开启后立即热同步恢复监控。
- `check_type`：基础探活方式，支持 `process`（匹配 `cmdline_pattern` 与 `proc_num`）、`port`（TCP 连通性）、`http`（校验 `http_url`、`http_method`、`http_json_path` 与 `http_expect`）、`systemd`（`systemd_unit`）、`docker`（`docker_container`）、`script`（`check_script`）。
- 叠加检测：`check_port=true`（附加校验 `port`）、`check_http=true`、`check_log=true`（按 `log_path` 和 `;` 分隔的 `log_keywords` 做增量游标监控）。
- 自愈控制：`heal_cmd`、`cwd`、`owner`（仅当 `owner` 可被 `os/user.Lookup` 解析为宿主机真实系统用户且 Agent 以 root 运行时才降权执行；非系统用户名（如中文责任人姓名或显示名）仅作为页面/告警责任人展示元数据）、`restart_limit`、`cooldown_sec`（指数退避基数）、`log_clean_max_files` 与 `log_clean_max_size_mb`（每 30 分钟自动清理旧日志）。

### 3. 远程执行、实时 SSE 流与告警拨测
- `POST /api/v1/tasks`：下发远程命令（支持 `?wait=true` 同步等待；默认立即返回 `task_id` 与 `stream_url`）
- `GET /api/v1/tasks` / `GET /api/v1/tasks/{id}`：查询任务列表与执行归档详情
- `POST /api/v1/tasks/{id}/cancel`：立即发送终止信号清理远程子进程树
- `GET /api/v1/tasks/{id}/stream`：**SSE 实时流**（推送 `started` / `stdout` / `stderr` / `done`，支持断线后或稍晚接入时的历史 chunk 回放）
- `GET /api/v1/events/stream`：**SSE 全局事件流**（实时广播 `node.online`、`node.offline`、`node.metric_alert`、`node.metrics_alert_toggled`、`service.heal`、`service.monitor_toggled`、`settings.metrics_alert_updated`）
- `GET /api/v1/settings/metrics-alert` / `PUT /api/v1/settings/metrics-alert` / `POST /api/v1/settings/metrics-alert/reset`：查询、热更新（持久化至 DB 并实时生效）或重置主机指标告警阈值、防抖动迟滞参数与冷却时间
- `GET /api/v1/heal-events` / `GET /api/v1/audit-logs`：查询服务自愈现场快照历史与全量操作审计日志
- `POST /api/v1/alerts/test`：发送测试通知，一次性验证已配置的 Webhook / 钉钉网关 / 邮件通道连通性（可选传 `{"mail_to":"..."}`）

---

## MCP 与 AI 远程调用

### MCP Server (`POST /mcp`)
内置符合 JSON-RPC 2.0 规范的 MCP HTTP 端点（支持 `initialize`、`notifications/initialized`、`ping`、`tools/list`、`tools/call`），内置 7 项受风控与审计护航的运维工具：

1. `list_nodes` — 检索全量或在线节点与最新负载快照
2. `get_node_detail` — 获取单节点详细资产、端口映射与近期指标趋势
3. `list_services` — 查看服务自愈规则与绑定节点
4. `get_heal_events` — 查询服务异常事件、重启前日志与负载现场快照及 AI 诊断结论
5. `read_remote_log` — 按路径和关键字安全拉取节点尾部日志
6. `execute_remote_command` — 在目标节点执行诊断/运维命令（受 `ai.read_only_mode` 与黑名单双重保护）
7. `control_node_or_service` — 切换维护模式、立即巡检或重启服务（`ai.read_only_mode=true` 时拦截）

在支持 Streamable HTTP MCP 的客户端（如 Claude Code / Cursor / Dify）中可直接挂载：
```text
URL: http://<server-ip>:50050/mcp?api_key=change-me-api-key
```

### HTTP AI 接口
- `GET /api/v1/ai/tools`：获取工具列表与 JSON Schema
- `POST /api/v1/ai/call`：直接调用指定运维工具
- `POST /api/v1/ai/chat`：通过 OpenAI 兼容模型执行多轮 Tool-Calling 自然语言运维对话

---

## 生产部署

### Agent (一键安装 / Systemd)
服务端镜像默认内置 `linux/amd64` 与 `linux/arm64` 静态二进制（`/opt/talos/agents/`），目标 Linux 主机可直接内网拉取安装（无需公网）：
```bash
curl -sSfL 'http://<talos-server-ip>:50050/api/v1/agents/install.sh' | sudo bash -s -- \
  --server '<talos-server-ip>:50052' \
  --download-base 'http://<talos-server-ip>:50050' \
  --token '<cluster-auth-token>'
```

手工部署方式：
```bash
sudo mkdir -p /usr/local/talos /etc/talos /var/lib/talos
sudo cp build/talos-agent /usr/local/talos/talos-agent
sudo cp agent.toml /etc/talos/agent.toml
sudo cp talos-agent.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now talos-agent
```

### Server (Docker / Kubernetes)
```bash
docker build --network=host -t talos-server:2.0 .
docker run -d --name talos-server \
  -v /etc/talos:/etc/talos \
  -v /var/lib/talos-server:/opt/talos/data \
  -p 50050:50050 -p 50052:50052 \
  talos-server:2.0
```

> **Kubernetes 部署提示**：Deployment 与 Service 需同时暴露 `:50050`（HTTP/SSE/MCP）与 `:50052`（Agent 双向 gRPC 流，如通过 NodePort 暴露则需将两个端口一并映射，Agent 的 `server_addr` 填写 `<NodeIP>:<gRPC-NodePort>`）；健康探针支持 `GET /healthz` 与 `GET /ping`。

### Agent 批量滚动升级（OTA）

已接入集群的在线节点可直接通过仓库内脚本滚动热升级（自动识别运行路径、`SHA-256` 校验、借助 `systemd-run` 脱离进程组切换及失败自动回滚）：

```bash
# 1. 编译静态二进制并上传制品源后获取 SHA256
make build-linux && sha256sum build/talos-agent

# 2. 金丝雀 -> 全量滚动升级 -> 全网进程 SHA256 核验
python3 scripts/rollout-agents.py \
  --server http://<talos-server-ip>:50050 \
  --pkg-url https://<repo>/talos-agent \
  --sha256 <64位SHA256> \
  --nodes all

python3 scripts/rollout-agents.py \
  --server http://<talos-server-ip>:50050 \
  --sha256 <64位SHA256> \
  --nodes all --verify-only
```

更多滚动升级参数、回滚机制及常见故障排查请查看完整文档 [docs/agent-upgrade.md](docs/agent-upgrade.md)。

---

## License

本项目基于 [Apache License 2.0](LICENSE) 开源。
