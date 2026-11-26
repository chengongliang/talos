#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AUTO_START=0
BASE_URL="${BASE_URL:-http://127.0.0.1:50050}"
API_KEY="${API_KEY:-change-me-api-key}"
AUTH_TOKEN="${AUTH_TOKEN:-smoke-cluster-token}"

for arg in "$@"; do
  case "$arg" in
    --auto)
      AUTO_START=1
      ;;
    -h|--help)
      cat <<EOF
Usage: $0 [--auto]
  --auto   Build if needed and launch isolated temporary talos-server and talos-agent processes,
           execute all 6 end-to-end smoke test cases, and clean up automatically.
  Without --auto, targets an already-running Talos Server at BASE_URL (default http://127.0.0.1:50050).
EOF
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

TMP_DIR=""
SERVER_PID=""
AGENT_PID=""
DEMO_PORT="${DEMO_PORT:-18099}"
LOCAL_API_URL="${LOCAL_API_URL:-http://127.0.0.1:50051}"
SVC_ID=""
NODE_ID=""

log() {
  printf '\n[SMOKE] %s\n' "$*"
}

fail() {
  printf '\n[SMOKE][FAIL] %s\n' "$*" >&2
  if [[ -n "$TMP_DIR" && -f "$TMP_DIR/server.log" ]]; then
    echo "--- server.log tail ---" >&2
    tail -n 30 "$TMP_DIR/server.log" >&2 || true
  fi
  if [[ -n "$TMP_DIR" && -f "$TMP_DIR/agent.log" ]]; then
    echo "--- agent.log tail ---" >&2
    tail -n 30 "$TMP_DIR/agent.log" >&2 || true
  fi
  exit 1
}

json_eval() {
  local expr="$1"
  if command -v jq >/dev/null 2>&1; then
    jq -r "$expr"
  elif command -v python3 >/dev/null 2>&1; then
    python3 -c '
import json, sys
data = json.load(sys.stdin)
expr = sys.argv[1]
if expr == ".nodes[0].id":
    print(data["nodes"][0]["id"])
elif expr == ".nodes | length":
    print(len(data["nodes"]))
elif expr == ".metrics | length":
    print(len(data["metrics"]))
elif expr == ".task_id":
    print(data["task_id"])
elif expr == ".status":
    print(data["status"])
elif expr == ".id":
    print(data["id"])
elif expr == ".lines[0]":
    print(data["lines"][0])
elif expr == ".result.isError":
    print(str(data["result"]["isError"]).lower())
elif expr == ".result.tools | length":
    print(len(data["result"]["tools"]))
' "$expr"
  else
    fail "Neither jq nor python3 is installed to parse JSON responses"
  fi
}

json_has_heal_snapshot_and_recovery() {
  if command -v jq >/dev/null 2>&1; then
    jq -r '([.events[]? | select((.log_snapshot // "") != "" and (.metrics_snapshot_json // "") != "")] | length > 0) and ([.events[]? | select(.event_type == "RECOVERED")] | length > 0)'
  else
    python3 -c '
import json, sys
evs = json.load(sys.stdin).get("events", [])
snap = any(e.get("log_snapshot") and e.get("metrics_snapshot_json") for e in evs)
rec = any(e.get("event_type") == "RECOVERED" for e in evs)
print("true" if (snap and rec) else "false")
'
  fi
}

json_has_blocked_audit() {
  if command -v jq >/dev/null 2>&1; then
    jq -r '[.logs[]? | select(.allowed == false)] | length > 0'
  else
    python3 -c '
import json, sys
logs = json.load(sys.stdin).get("logs", [])
print("true" if any(not l.get("allowed", True) for l in logs) else "false")
'
  fi
}

build_file_sync_payload() {
  local target="$1"
  local content="$2"
  local post_cmd="$3"
  if command -v jq >/dev/null 2>&1; then
    jq -n --arg t "$target" --arg c "$content" --arg p "$post_cmd" \
      '{target_path: $t, file_mode: 493, content: $c, post_cmd: $p}'
  else
    python3 -c '
import json, sys
print(json.dumps({
    "target_path": sys.argv[1],
    "file_mode": 493,
    "content": sys.argv[2],
    "post_cmd": sys.argv[3],
}))
' "$target" "$content" "$post_cmd"
  fi
}

pick_free_port() {
  if command -v python3 >/dev/null 2>&1; then
    python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
  else
    echo $((20000 + RANDOM % 20000))
  fi
}

cleanup() {
  set +e
  if [[ -n "$SVC_ID" ]]; then
    curl -s -X DELETE -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/services/$SVC_ID" >/dev/null 2>&1 || true
  fi
  pkill -f "http.server ${DEMO_PORT}" >/dev/null 2>&1 || true
  pkill -f "talos-demo-port-${DEMO_PORT}" >/dev/null 2>&1 || true
  if [[ -n "$AGENT_PID" ]]; then
    kill -TERM "$AGENT_PID" >/dev/null 2>&1 || true
    wait "$AGENT_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$SERVER_PID" ]]; then
    kill -TERM "$SERVER_PID" >/dev/null 2>&1 || true
    wait "$SERVER_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT

if ! command -v curl >/dev/null 2>&1; then
  fail "curl is required"
fi

DEMO_DIR="/tmp/talos-demo-$$"
if [[ "$AUTO_START" -eq 1 ]]; then
  TMP_DIR="$(mktemp -d /tmp/talos-smoke.XXXXXX)"
  DEMO_DIR="$TMP_DIR/demo-svc"

  if [[ ! -x "$ROOT_DIR/build/talos-server" || ! -x "$ROOT_DIR/build/talos-agent" ]]; then
    log "Building talos-server and talos-agent..."
    (cd "$ROOT_DIR" && make build >/dev/null)
  fi

  HTTP_PORT="$(pick_free_port)"
  GRPC_PORT="$(pick_free_port)"
  LOCAL_PORT="$(pick_free_port)"
  DEMO_PORT="$(pick_free_port)"

  BASE_URL="http://127.0.0.1:${HTTP_PORT}"
  LOCAL_API_URL="http://127.0.0.1:${LOCAL_PORT}"
  API_KEY="smoke-api-key"

  cat > "$TMP_DIR/server.toml" <<EOF
http_addr = "127.0.0.1:${HTTP_PORT}"
grpc_addr = "127.0.0.1:${GRPC_PORT}"
node_offline_timeout_sec = 30

[database]
driver = "sqlite"
dsn = "${TMP_DIR}/talos-smoke.db"
retention_days = 7

[security]
auth_token = "${AUTH_TOKEN}"
api_key = "${API_KEY}"

[metrics_alert]
enabled = false

[ai]
enabled = true
read_only_mode = true
auto_diagnose_on_alert = false
EOF

  cat > "$TMP_DIR/agent.toml" <<EOF
node_id = "smoke-node-1"
host_name = "smoke-local"
server_addr = "127.0.0.1:${GRPC_PORT}"
local_api_addr = "127.0.0.1:${LOCAL_PORT}"
state_dir = "${TMP_DIR}/agent-state"
collect_interval_sec = 1
check_interval_sec = 1
default_task_timeout_sec = 30
auth_token = "${AUTH_TOKEN}"

[labels]
env = "smoke"
role = "all-in-one"
EOF

  log "Starting isolated talos-server (${BASE_URL}) and talos-agent..."
  "$ROOT_DIR/build/talos-server" run -cd "$TMP_DIR" >"$TMP_DIR/server.log" 2>&1 &
  SERVER_PID=$!

  for _ in $(seq 1 30); do
    if curl -sf "$BASE_URL/healthz" >/dev/null 2>&1; then
      break
    fi
    sleep 0.2
  done
  curl -sf "$BASE_URL/healthz" >/dev/null || fail "talos-server failed to start"

  "$ROOT_DIR/build/talos-agent" run -cd "$TMP_DIR" >"$TMP_DIR/agent.log" 2>&1 &
  AGENT_PID=$!
else
  mkdir -p "$DEMO_DIR"
  TMP_DIR="$DEMO_DIR"
fi

log "Waiting for agent registration and initial host metrics..."
for _ in $(seq 1 40); do
  NODES_JSON="$(curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes?online_only=true" || true)"
  if [[ -n "$NODES_JSON" ]]; then
    CNT="$(printf '%s' "$NODES_JSON" | json_eval '.nodes | length' 2>/dev/null || echo 0)"
    if [[ "$CNT" -ge 1 ]]; then
      NODE_ID="$(printf '%s' "$NODES_JSON" | json_eval '.nodes[0].id')"
      METRICS_JSON="$(curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes/$NODE_ID/metrics?minutes=10&limit=5" || true)"
      M_CNT="$(printf '%s' "$METRICS_JSON" | json_eval '.metrics | length' 2>/dev/null || echo 0)"
      if [[ "$M_CNT" -ge 1 ]]; then
        break
      fi
    fi
  fi
  sleep 0.25
done
[[ -n "$NODE_ID" ]] || fail "No online node registered"
echo "  -> Online node: $NODE_ID"

log "Case 1: Node inventory, host load metrics, and local agent /status"
curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/nodes/$NODE_ID" >/dev/null || fail "get node detail failed"
curl -sf "$LOCAL_API_URL/status" >/dev/null || fail "agent local /status unreachable"
echo "  -> Node inventory, metrics, and local /status verified."

log "Case 2: Remote task execution with real-time SSE stdout/stderr streaming"
TASK_ID="$(curl -sf -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_id\":\"$NODE_ID\",\"command\":\"for i in 1 2 3; do echo step-\$i; if [ \$i -eq 2 ]; then echo warn-\$i >&2; fi; sleep 0.2; done\",\"timeout_sec\":15}" | json_eval '.task_id')"
[[ -n "$TASK_ID" ]] || fail "create streaming task failed"

SSE_OUT="$(curl -sN --max-time 10 -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$TASK_ID/stream")"
printf '%s\n' "$SSE_OUT" | grep -q 'step-1' || fail "SSE missing step-1: $SSE_OUT"
printf '%s\n' "$SSE_OUT" | grep -q 'warn-2' || fail "SSE missing stderr warn-2: $SSE_OUT"
printf '%s\n' "$SSE_OUT" | grep -q 'event: done' || fail "SSE missing done event: $SSE_OUT"
echo "  -> SSE stream delivered stdout, stderr, and done event for task $TASK_ID."

log "Case 3: CommandGuard dangerous command blocking and running task cancellation"
HTTP_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_id\":\"$NODE_ID\",\"command\":\"rm -rf /\"}")"
[[ "$HTTP_CODE" == "400" ]] || fail "expected 400 for dangerous command, got $HTTP_CODE"

SLOW_ID="$(curl -sf -X POST "$BASE_URL/api/v1/tasks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_id\":\"$NODE_ID\",\"command\":\"echo start; sleep 30\"}" | json_eval '.task_id')"
sleep 0.3
curl -sf -X POST -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$SLOW_ID/cancel" >/dev/null
TASK_STATUS=""
for _ in $(seq 1 20); do
  TASK_STATUS="$(curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/tasks/$SLOW_ID" | json_eval '.status')"
  if [[ "$TASK_STATUS" == "cancelled" ]]; then
    break
  fi
  sleep 0.2
done
[[ "$TASK_STATUS" == "cancelled" ]] || fail "expected cancelled task status, got $TASK_STATUS"
echo "  -> Dangerous command blocked (HTTP 400) and slow task cancelled cleanly."

log "Case 4: File sync, TCP port self-healing with snapshots, incremental log trigger, and remote log read"
mkdir -p "$DEMO_DIR"
START_SCRIPT="$DEMO_DIR/start.sh"
APP_LOG="$DEMO_DIR/app.log"
if command -v python3 >/dev/null 2>&1; then
  HEAL_BODY="#!/bin/sh
pkill -f 'http.server ${DEMO_PORT}' 2>/dev/null || true
nohup python3 -m http.server ${DEMO_PORT} --bind 127.0.0.1 --directory ${DEMO_DIR} </dev/null >> ${APP_LOG} 2>&1 &
"
else
  HEAL_BODY="#!/bin/sh
pkill -f 'talos-demo-port-${DEMO_PORT}' 2>/dev/null || true
nohup sh -c 'while true; do printf \"HTTP/1.1 200 OK\\r\\nContent-Length: 2\\r\\n\\r\\nok\" | nc -l -p ${DEMO_PORT}; done # talos-demo-port-${DEMO_PORT}' </dev/null >> ${APP_LOG} 2>&1 &
"
fi

SYNC_PAYLOAD="$(build_file_sync_payload "$START_SCRIPT" "$HEAL_BODY" "echo 'INFO boot ready' > ${APP_LOG}")"
curl -sf -X POST "$BASE_URL/api/v1/nodes/$NODE_ID/files" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "$SYNC_PAYLOAD" >/dev/null || fail "file sync failed"

SVC_ID="$(curl -sf -X POST "$BASE_URL/api/v1/services" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{
    \"name\":\"smoke-demo-http-${DEMO_PORT}\",
    \"env\":\"smoke\",
    \"cwd\":\"${DEMO_DIR}\",
    \"check_type\":\"port\",
    \"check_port\":true,
    \"port\":${DEMO_PORT},
    \"check_log\":true,
    \"log_path\":\"${APP_LOG}\",
    \"log_keywords\":\"ERROR;PANIC\",
    \"heal_cmd\":\"${START_SCRIPT}\",
    \"restart_limit\":3,
    \"check_interval_sec\":1,
    \"cooldown_sec\":1
  }" | json_eval '.id')"
[[ -n "$SVC_ID" ]] || fail "create service failed"

curl -sf -X PUT "$BASE_URL/api/v1/services/$SVC_ID/bindings" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"node_ids\":[\"$NODE_ID\"]}" >/dev/null || fail "bind service failed"

HEAL_OK="false"
for _ in $(seq 1 40); do
  EV_JSON="$(curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/heal-events?node_id=$NODE_ID&service_name=smoke-demo-http-${DEMO_PORT}")"
  HEAL_OK="$(printf '%s' "$EV_JSON" | json_has_heal_snapshot_and_recovery)"
  if [[ "$HEAL_OK" == "true" ]]; then
    break
  fi
  sleep 0.25
done
[[ "$HEAL_OK" == "true" ]] || fail "service did not self-heal with snapshot and recovery in time"

echo "$(date '+%F %T') PANIC simulated crash" >> "$APP_LOG"
sleep 1.5
LOG_LINE="$(curl -sf -X POST "$BASE_URL/api/v1/nodes/$NODE_ID/logs" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"file_path\":\"${APP_LOG}\",\"tail_lines\":10,\"keyword\":\"PANIC\"}" | json_eval '.lines[0]')"
printf '%s' "$LOG_LINE" | grep -q 'PANIC simulated crash' || fail "remote log read missed PANIC line: $LOG_LINE"
echo "  -> Service auto-healed port ${DEMO_PORT}, captured crash snapshot, and passed remote log query."

log "Case 5: MCP JSON-RPC tools/list, read-only execution, and mutating command blocking"
TOOL_COUNT="$(curl -sf -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | json_eval '.result.tools | length')"
[[ "$TOOL_COUNT" -ge 6 ]] || fail "unexpected MCP tool count: $TOOL_COUNT"

MCP_OK_ERR="$(curl -sf -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"execute_remote_command\",\"arguments\":{\"node_id\":\"$NODE_ID\",\"command\":\"uname -s\"}}}" | json_eval '.result.isError')"
[[ "$MCP_OK_ERR" == "false" ]] || fail "expected MCP read-only command to succeed"

MCP_BLOCK_ERR="$(curl -sf -X POST "$BASE_URL/mcp" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"execute_remote_command\",\"arguments\":{\"node_id\":\"$NODE_ID\",\"command\":\"touch /tmp/should-be-blocked\"}}}" | json_eval '.result.isError')"
[[ "$MCP_BLOCK_ERR" == "true" ]] || fail "expected MCP mutating command to be blocked under read_only_mode"
echo "  -> MCP tools/list ($TOOL_COUNT tools) and read-only guardrail verified."

log "Case 6: Security audit trail verification"
AUDIT_JSON="$(curl -sf -H "X-API-Key: $API_KEY" "$BASE_URL/api/v1/audit-logs")"
HAS_BLOCKED="$(printf '%s' "$AUDIT_JSON" | json_has_blocked_audit)"
[[ "$HAS_BLOCKED" == "true" ]] || fail "expected blocked audit log entry"
echo "  -> Security audit logs verified."

log "ALL SMOKE TESTS PASSED SUCCESSFULLY!"
