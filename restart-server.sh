#!/bin/bash
set -euo pipefail

pkill -TERM -f "talos-server" || true
sleep 2
cd /etc/talos
mkdir -p /etc/talos/logs
nohup /usr/local/talos/talos-server run -cd /etc/talos >> /etc/talos/logs/server.log 2>&1 &
