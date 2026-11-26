# Talos 2.0 本地测试与功能验证指南

本文档提供一组可在本地直接执行的测试用例，用于快速验证 Talos 的**资产自动注册、系统负载监控、SSE 实时命令输出流、安全风控拦截、服务自愈与现场快照、增量日志游标以及 MCP / AI 远程调用**能力。

> 提示：你也可以直接运行仓库内置的一键冒烟测试脚本，自动拉起本地临时 Server 与 Agent 并完整跑通下述所有验证步骤：
> ```bash
> make smoke-test
> # 或手动执行
> ./scripts/smoke-test.sh --auto
> ```

---

## 准备工作：启动本地 Server 与 Agent

默认配置 [server.toml](../server.toml) 使用免外部依赖的本地 SQLite（`./data/talos.db`），打开 3 个终端窗口并进入仓库根目录：

1. **终端 1：启动 Server**
   ```bash
   make build-linux   # 若尚未构建，先编译二进制
   ./build/talos-server run -cd .
   ```
2. **终端 2：启动 Agent**
   ```bash
   ./build/talos-agent run -cd .
   ```
3. **终端 3：初始化环境变量（测试操作终端）**
   ```bash
   export BASE_URL="http://127.0.0.1:50050"
   export API_KEY="change-me-api-key"

   # 提取自动注册的本机节点 ID
   export NODE_ID=$(curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes" | jq -r '.nodes[0].id')
   echo "当前在线节点 ID: $NODE_ID"
   ```
   > **无 `jq` 兼容提示**：若本机未安装 `jq`，可将 `| jq` 替换为 `| python3 -m json.tool` 或直接去掉管道查看原始 JSON，并手动从返回值里复制 `.nodes[0].id` 赋值给 `NODE_ID`。

---

## 用例 1：节点资产自动发现与系统负载监控

```bash
# 1. 查看节点详情（硬件规格、磁盘分区、本机当前监听端口与进程映射、最新负载快照）
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes/$NODE_ID" | jq

# 2. 等待约 10 秒后查看历史时序负载指标（CPU、Load1/5/15、内存、Inode、网络吞吐、FD、TCP 状态、僵尸进程、OOM）
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes/$NODE_ID/metrics?minutes=10&limit=5" | jq

# 3. 访问 Agent 仅绑定在 127.0.0.1 的本地只读状态接口
curl -s http://127.0.0.1:50051/status | jq
```

**预期效果**：无需手工录入 IP，节点自动上线并周期上报系统负载和监听端口列表。

---

## 用例 2：远程命令逐行实时回传（SSE 实时流）

下发一个持续 5 秒、混合 `stdout` 与 `stderr` 的脚本任务，并通过 SSE 实时流逐行接收输出：

```bash
TASK_ID=$(curl -s -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d @- <<EOF | jq -r '.task_id'
{
  "node_id": "$NODE_ID",
  "command": "for i in 1 2 3 4 5; do echo \"[stdout] 正在执行第 \$i 步...\"; if [ \$i -eq 3 ]; then echo \"[stderr] 第 3 步模拟告警输出\" >&2; fi; sleep 1; done; echo '执行全部完成!'",
  "timeout_sec": 30
}
EOF
)

echo "任务已下发 ($TASK_ID)，实时接收 Agent 输出流："
curl -N -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$TASK_ID/stream"
```

**预期效果**：终端每秒实时打印一条 `event: stdout` 或 `event: stderr` 事件，全部执行完成后收到 `event: done`（含 `exit_code: 0` 与耗时 `duration_ms`）并自动结束流。

---

## 用例 3：高危命令拦截与运行中任务强制取消

```bash
# 1. 高危指令拦截（立即返回 HTTP 400 并记录安全审计）
curl -i -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_id\": \"$NODE_ID\", \"command\": \"rm -rf /\"}"

# 2. 中途取消慢任务（连同子进程组一并终止）
SLOW_ID=$(curl -s -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_id\": \"$NODE_ID\", \"command\": \"echo running...; sleep 60; echo should-not-print\"}" | jq -r '.task_id')

sleep 1
curl -s -X POST -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$SLOW_ID/cancel" | jq
sleep 1
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$SLOW_ID" | jq
```

**预期效果**：高危命令被拦截；慢任务状态迅速转为 `cancelled`。

---

## 用例 4：文件分发 -> 端口自愈 -> 故障快照 -> 增量日志游标

通过代理文件下发接口部署一个监听 `18099` 端口的演示 HTTP 服务，验证完整的“宕机快照留存 -> 自动重启恢复 -> 增量日志单次触发”闭环：

```bash
# 1. 安全下发启动脚本并初始化日志文件
curl -s -X POST "$BASE_URL/api/v1/nodes/$NODE_ID/files" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d @- <<'EOF' | jq
{
  "target_path": "/tmp/talos-demo/start.sh",
  "file_mode": 493,
  "content": "#!/bin/sh\npkill -f 'http.server 18099' 2>/dev/null || true\nnohup python3 -m http.server 18099 --bind 127.0.0.1 --directory /tmp/talos-demo </dev/null >> /tmp/talos-demo/app.log 2>&1 &\necho 'demo http server started on 18099'\n",
  "post_cmd": "echo '2026-11-25 INFO service initialized' > /tmp/talos-demo/app.log"
}
EOF

# 2. 创建服务自愈策略（TCP 18099 端口探活 + 增量日志关键字监控，巡检间隔 3 秒）
SVC_ID=$(curl -s -X POST "$BASE_URL/api/v1/services" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "demo-http",
    "env": "dev",
    "cwd": "/tmp/talos-demo",
    "check_type": "port",
    "check_port": true,
    "port": 18099,
    "check_log": true,
    "log_path": "/tmp/talos-demo/app.log",
    "log_keywords": "ERROR;PANIC",
    "heal_cmd": "/tmp/talos-demo/start.sh",
    "restart_limit": 3,
    "check_interval_sec": 3,
    "cooldown_sec": 5
  }' | jq -r '.id')

# 3. 绑定到当前节点并实时同步配置
curl -s -X PUT "$BASE_URL/api/v1/services/$SVC_ID/bindings" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_ids\": [\"$NODE_ID\"]}" | jq

# 等待约 4~6 秒观察自愈完成
sleep 5
ss -lntp | grep 18099
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/heal-events?node_id=$NODE_ID" | jq

# 4. 往日志追加一行 PANIC 验证增量游标触发一次自愈，且不会无限重复重启
echo "$(date '+%F %T') PANIC simulated worker crash" >> /tmp/talos-demo/app.log
sleep 5
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/heal-events?node_id=$NODE_ID" | jq '.events[0:3]'

# 5. 远程安全检索节点尾部日志
curl -s -X POST "$BASE_URL/api/v1/nodes/$NODE_ID/logs" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"file_path": "/tmp/talos-demo/app.log", "tail_lines": 20, "keyword": "PANIC"}' | jq
```

**预期效果**：`18099` 端口被自动拉起；`heal-events` 记录了 `RESTARTING`（携带 `log_snapshot`、`metrics_snapshot_json` 与 `last_cmd_output`）以及 `RECOVERED`；追加日志后仅触发一次重启。

---

## 用例 5：AI 远程调用（MCP 协议 + 只读护栏 + 大模型自然语言运维）

### 5.1 标准 MCP JSON-RPC 2.0 接口调用

```bash
# 1. MCP 握手初始化
curl -s -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc": "2.0", "id": 1, "method": "initialize"}' | jq

# 2. 获取注册的工具清单
curl -s -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc": "2.0", "id": 2, "method": "tools/list"}' | jq

# 3. 执行只读诊断命令（放行并返回结果）
curl -s -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{
    \"jsonrpc\": \"2.0\",
    \"id\": 3,
    \"method\": \"tools/call\",
    \"params\": {
      \"name\": \"execute_remote_command\",
      \"arguments\": {
        \"node_id\": \"$NODE_ID\",
        \"command\": \"ps aux | head -n 5 && df -h\"
      }
    }
  }" | jq

# 4. 尝试执行写操作命令（在 ai.read_only_mode=true 下被拦截，返回 isError: true）
curl -s -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{
    \"jsonrpc\": \"2.0\",
    \"id\": 4,
    \"method\": \"tools/call\",
    \"params\": {
      \"name\": \"execute_remote_command\",
      \"arguments\": {
        \"node_id\": \"$NODE_ID\",
        \"command\": \"rm -f /tmp/talos-demo/app.log\"
      }
    }
  }" | jq
```

在 Claude Code / Cursor 等 MCP 客户端中可直接配置 HTTP MCP 地址：`http://127.0.0.1:50050/mcp?api_key=change-me-api-key`。

### 5.2 内置大模型自然语言运维与故障诊断（可选）

在 [server.toml](../server.toml) 的 `[ai]` 段填写任意 OpenAI 兼容模型参数：

```toml
[ai]
enabled = true
base_url = "https://api.deepseek.com/v1"
api_key = "sk-xxx"
model = "deepseek-chat"
read_only_mode = true
auto_diagnose_on_alert = true
```

重启 Server 后即可通过自然语言查询节点状态与故障原因：

```bash
curl -s -X POST "$BASE_URL/api/v1/ai/chat" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"prompt": "帮我检查当前在线节点的负载和磁盘使用情况，并分析最近 demo-http 服务的自愈事件原因"}' | jq
```

---

## 用例 6：查看全链路审计日志与清理演示资源

```bash
# 查看所有 API / MCP / AI 放行与拦截审计记录
curl -s -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/audit-logs" | jq

# 清理演示服务与临时目录
curl -s -X DELETE -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/services/$SVC_ID" | jq
pkill -f "http.server 18099" || true
rm -rf /tmp/talos-demo
```
