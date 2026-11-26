#!/bin/bash
set -euo pipefail

pkill -TERM -f "talos-agent" || true
sleep 2
cd /etc/talos
mkdir -p /etc/talos/logs
nohup /usr/local/talos/talos-agent run -cd /etc/talos >> /etc/talos/logs/agent.log 2>&1 &
