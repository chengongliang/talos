#!/usr/bin/env python3
"""Rolling OTA upgrade and verification tool for Talos 2.0 agents."""

import argparse
import json
import os
import re
import shlex
import sys
import time
import urllib.error
import urllib.request


def build_ota_command(pkg_url: str, expected_sha: str) -> str:
    quoted_url = shlex.quote(pkg_url)
    quoted_sha = shlex.quote(expected_sha)
    return f"""set -eu
EXPECTED_SHA={quoted_sha}
PKG_URL={quoted_url}

RAW_EXE=$(readlink "/proc/$PPID/exe" 2>/dev/null || true)
BIN_PATH=$(printf '%s' "$RAW_EXE" | sed 's/ (deleted)$//')
case "$BIN_PATH" in
  *talos-agent*|*Talos-agent*) ;;
  *)
    BIN_PATH=""
    for p in /proc/[0-9]*/exe; do
      r=$(readlink "$p" 2>/dev/null || true)
      t=$(printf '%s' "$r" | sed 's/ (deleted)$//')
      case "$t" in
        *talos-agent*|*Talos-agent*) RAW_EXE="$r"; BIN_PATH="$t"; break ;;
      esac
    done
    ;;
esac
if [ -z "$BIN_PATH" ]; then
  echo "ERROR: could not locate running talos-agent binary" >&2
  exit 1
fi

IS_DELETED=0
case "$RAW_EXE" in
  *" (deleted)") IS_DELETED=1 ;;
esac

CUR_SHA=$(sha256sum "$BIN_PATH" 2>/dev/null | awk '{{print $1}}' || true)
if [ "$CUR_SHA" = "$EXPECTED_SHA" ] && [ "$IS_DELETED" -eq 0 ]; then
  echo "SKIP: $BIN_PATH already at $EXPECTED_SHA"
  exit 0
fi

curl -fsSLk --connect-timeout 10 --max-time 60 "$PKG_URL" -o /tmp/talos-agent.new
echo "$EXPECTED_SHA  /tmp/talos-agent.new" | sha256sum -c -
chmod 0755 /tmp/talos-agent.new
/tmp/talos-agent.new --version
cp -af "$BIN_PATH" "${{BIN_PATH}}.bak"

cat > /tmp/talos-ota-cutover.sh <<EOF
#!/bin/sh
exec >/var/log/talos-ota.log 2>&1
sleep 2
if command -v systemctl >/dev/null 2>&1 && systemctl cat talos-agent >/dev/null 2>&1; then
  systemctl stop talos-agent || true
  mv -f /tmp/talos-agent.new "$BIN_PATH"
  chmod 0755 "$BIN_PATH"
  systemctl start talos-agent || {{
    cp -af "${{BIN_PATH}}.bak" "$BIN_PATH"
    systemctl start talos-agent || true
    exit 1
  }}
else
  pkill -TERM -x talos-agent || true
  sleep 1
  mv -f /tmp/talos-agent.new "$BIN_PATH"
  chmod 0755 "$BIN_PATH"
  nohup "$BIN_PATH" -c /etc/talos/agent.toml >/dev/null 2>&1 &
fi
echo "UPGRADE_OK $(date)"
EOF
chmod 0755 /tmp/talos-ota-cutover.sh

if command -v systemd-run >/dev/null 2>&1; then
  UNIT="talos-ota-$(date +%s)-$$"
  systemd-run --unit="$UNIT" /bin/sh /tmp/talos-ota-cutover.sh >/tmp/talos-ota-launch.log 2>&1
else
  nohup setsid /bin/sh /tmp/talos-ota-cutover.sh </dev/null >/tmp/talos-ota-launch.log 2>&1 &
fi
echo "SCHEDULED: $BIN_PATH ($CUR_SHA -> $EXPECTED_SHA)"
"""


def build_verify_command() -> str:
    return """set -eu
RAW_EXE=$(readlink "/proc/$PPID/exe" 2>/dev/null || true)
[ -n "$RAW_EXE" ] || { echo "ERROR: empty /proc/PPID/exe" >&2; exit 1; }
sha256sum "$RAW_EXE"
"$RAW_EXE" --version
"""


class TalosClient:
    def __init__(self, server_url: str, api_key: str) -> None:
        self.server_url = server_url.rstrip("/")
        self.api_key = api_key.strip()

    def request_json(self, method: str, path: str, payload: dict | None = None) -> dict:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"X-Caller": "rollout-agents"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        req = urllib.request.Request(f"{self.server_url}{path}", data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code} on {method} {path}: {detail}") from exc

    def list_nodes(self) -> list[dict]:
        return self.request_json("GET", "/api/v1/nodes?page_size=200").get("nodes", [])


def dispatch_and_wait(
    client: TalosClient,
    nodes: list[dict],
    command: str,
    batch_size: int,
    spacing_sec: float,
    timeout_sec: int,
) -> list[dict]:
    dispatched: list[tuple[dict, str]] = []
    for idx, node in enumerate(nodes):
        if idx > 0:
            time.sleep(spacing_sec)
        resp = client.request_json(
            "POST",
            "/api/v1/tasks",
            {
                "node_id": node["id"],
                "command": command,
                "timeout_sec": timeout_sec,
            },
        )
        tid = resp["task_id"]
        print(f"  dispatched -> {node['hostname']} ({node['primary_ip']}, {node['id']}): task_id={tid}", flush=True)
        dispatched.append((node, tid))
        if batch_size > 0 and (idx + 1) % batch_size == 0 and idx + 1 < len(nodes):
            print(f"  batch checkpoint: {idx + 1}/{len(nodes)} dispatched", flush=True)

    results = []
    pending = list(dispatched)
    deadline = time.time() + timeout_sec + 15
    while pending and time.time() < deadline:
        next_pending = []
        for node, tid in pending:
            t = client.request_json("GET", f"/api/v1/tasks/{tid}")
            st = t.get("status", "")
            if st in ("finished", "failed", "cancelled", "rejected"):
                results.append({"node": node, "task": t})
            else:
                next_pending.append((node, tid))
        pending = next_pending
        if pending:
            time.sleep(1.5)

    for node, tid in pending:
        results.append(
            {
                "node": node,
                "task": {"task_id": tid, "status": "timeout", "exit_code": -1, "output": "poll timeout"},
            }
        )
    return results


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description="Rolling OTA upgrade and binary SHA-256 verification tool for Talos 2.0 agents."
    )
    ap.add_argument(
        "--server",
        default=os.environ.get("TALOS_SERVER_URL", "http://127.0.0.1:50050"),
        help="Talos Server HTTP base URL (env: TALOS_SERVER_URL, default: http://127.0.0.1:50050)",
    )
    ap.add_argument(
        "--api-key",
        default=os.environ.get("TALOS_API_KEY", ""),
        help="Talos Server API Key if configured (env: TALOS_API_KEY)",
    )
    ap.add_argument(
        "--pkg-url",
        default="",
        help="Download URL for talos-agent binary (required unless --verify-only)",
    )
    ap.add_argument(
        "--sha256",
        required=True,
        help="Expected 64-char hex SHA-256 checksum of talos-agent binary",
    )
    ap.add_argument(
        "--nodes",
        default="all",
        help="Comma-separated node IDs or 'all' for every online node (default: all)",
    )
    ap.add_argument(
        "--verify-only",
        action="store_true",
        help="Verify live /proc/$PPID/exe SHA-256 and version across target nodes without modifying binaries",
    )
    ap.add_argument("--batch-size", type=int, default=5, help="Checkpoint interval across nodes (default: 5)")
    ap.add_argument("--spacing", type=float, default=2.0, help="Seconds between task dispatches (default: 2.0)")
    ap.add_argument("--wait-reconnect", type=float, default=8.0, help="Initial wait seconds before online check (default: 8.0)")
    ap.add_argument("--timeout", type=int, default=90, help="Remote task timeout seconds (default: 90)")
    return ap.parse_args()


def main() -> int:
    args = parse_args()
    expected_sha = args.sha256.strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha):
        print("ERROR: --sha256 must be a valid 64-character hex digest", file=sys.stderr)
        return 2
    if not args.verify_only and not args.pkg_url.strip():
        print("ERROR: --pkg-url is required unless --verify-only is set", file=sys.stderr)
        return 2

    client = TalosClient(args.server, args.api_key)
    all_nodes = client.list_nodes()
    by_id = {n["id"]: n for n in all_nodes}

    if args.nodes.strip().lower() == "all":
        targets = [n for n in all_nodes if n.get("online")]
    else:
        ids = [x.strip() for x in args.nodes.split(",") if x.strip()]
        targets = []
        for nid in ids:
            if nid not in by_id:
                print(f"ERROR: node {nid!r} not found", file=sys.stderr)
                return 2
            if not by_id[nid].get("online"):
                print(f"ERROR: node {nid!r} is offline", file=sys.stderr)
                return 2
            targets.append(by_id[nid])

    if not targets:
        print("No online target nodes matched.")
        return 0

    command = build_verify_command() if args.verify_only else build_ota_command(args.pkg_url.strip(), expected_sha)
    mode = "VERIFY" if args.verify_only else "UPGRADE"
    print(f"[{mode}] targeting {len(targets)} online node(s) via {client.server_url}...", flush=True)

    results = dispatch_and_wait(client, targets, command, args.batch_size, args.spacing, args.timeout)
    failed = 0
    scheduled_count = 0
    for item in results:
        n = item["node"]
        t = item["task"]
        out = (t.get("output") or "").strip().replace("\n", " | ")
        ok = t.get("status") == "finished" and t.get("exit_code") == 0
        if args.verify_only and expected_sha not in out:
            ok = False
        if not ok:
            failed += 1
        if "SCHEDULED:" in out:
            scheduled_count += 1
        tag = "OK" if ok else "FAIL"
        print(f"  [{tag}] {n['hostname']} ({n['primary_ip']}): status={t.get('status')} exit={t.get('exit_code')} :: {out}")

    if failed:
        print(f"[{mode}] {failed} node(s) failed!", file=sys.stderr)
        return 1

    if not args.verify_only and scheduled_count > 0:
        print(f"[UPGRADE] waiting {args.wait_reconnect}s for {scheduled_count} node(s) to cut over & reconnect...", flush=True)
        time.sleep(args.wait_reconnect)
        target_ids = {n["id"] for n in targets}
        deadline = time.time() + 25
        offline: list[dict] = []
        while time.time() < deadline:
            cur = client.list_nodes()
            offline = [n for n in cur if n["id"] in target_ids and not n.get("online")]
            if not offline:
                break
            time.sleep(2.0)
        if offline:
            print("ERROR: offline nodes after cutover:", [(n["hostname"], n["primary_ip"]) for n in offline], file=sys.stderr)
            return 1
        print(f"[UPGRADE] all {len(targets)} target nodes online after cutover.", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
