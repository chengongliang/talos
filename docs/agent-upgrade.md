# Talos Agent OTA 滚动升级指南

本文档汇总了 **Talos 2.0** 在线节点通过 Server 远程任务总线执行全自动灰度热升级（OTA）的标准操作步骤与常见故障排查。

---

## 一、在线节点批量滚动热升级（OTA）

已经接入 Talos 2.0 Server（gRPC 双向流）的节点，无需逐台 SSH 登录或借助 Ansible，直接使用仓库自带脚本 [scripts/rollout-agents.py](../scripts/rollout-agents.py) 即可通过 Server API 完成灰度升级。

### 1. 编译静态二进制并上传制品源

```bash
# 编译纯静态 Linux 二进制（输出 build/talos-agent）
make build-linux
sha256sum build/talos-agent
```

将 `build/talos-agent` 上传到 HTTP/HTTPS 文件源或制品仓库（例如 `https://repo.example.com/talos/talos-agent`），并记录上方输出的 64 位 `SHA256`。

### 2. 三步标准滚动升级流程

为降低全网同时断连风险，建议按 **金丝雀 -> 全量滚动 -> 指纹复核** 三步执行（若服务端开启了 `security.api_key`，传入 `--api-key <KEY>` 或设置 `TALOS_API_KEY` 环境变量）：

```bash
export TALOS_SERVER_URL="http://<talos-server-ip>:50050"   # K8s NodePort 环境例如 :30050
PKG_URL="https://repo.example.com/talos/talos-agent"
SHA256="<替换为 sha256sum build/talos-agent 的值>"

# 第 1 步：金丝雀先行验证（建议各选 1 台不同发行版节点，例如 CentOS 与 Ubuntu）
python3 scripts/rollout-agents.py \
  --pkg-url "$PKG_URL" \
  --sha256 "$SHA256" \
  --nodes "<canary-node-id-1>,<canary-node-id-2>"

# 验证金丝雀真实运行进程 SHA256
python3 scripts/rollout-agents.py \
  --sha256 "$SHA256" \
  --nodes "<canary-node-id-1>,<canary-node-id-2>" \
  --verify-only

# 第 2 步：滚动升级全部在线节点（每 5 台分段，间隔 2 秒；已升级节点自动 SKIP）
python3 scripts/rollout-agents.py \
  --pkg-url "$PKG_URL" \
  --sha256 "$SHA256" \
  --nodes all \
  --batch-size 5 \
  --spacing 2.0

# 第 3 步：全网运行进程指纹核验（检查 /proc/$PPID/exe 是否全量切换完成）
python3 scripts/rollout-agents.py \
  --sha256 "$SHA256" \
  --nodes all \
  --verify-only \
  --batch-size 10 \
  --spacing 0.4
```

如需在单机本地确认 Agent 运行状态与版本号，可执行：
```bash
curl -s http://127.0.0.1:50051/healthz
# 期望返回: {"connected":true,"node_id":"...","status":"ok","version":"2.0.0"}
```

### 3. 升级脚本核心防坑机制说明

1. **异构路径自动识别**：不同节点的 Agent 安装路径可能不统一（如 `/usr/local/bin/talos-agent`、`/usr/local/talos/talos-agent` 或 `/etc/talos/talos-agent`）。脚本通过 `readlink /proc/$PPID/exe`（并剥离可能存在的 ` (deleted)` 后缀，失败时扫描 `/proc/[0-9]*/exe`）精准定位当前运行的真实可执行文件。
2. **脱离进程组防自杀（兼容 CentOS 7 `systemd 219`）**：若直接在任务子进程中执行 `systemctl stop talos-agent`，会连同升级脚本自身一起被杀掉导致无法 `start`。脚本将 `stop -> mv 原子替换 -> start` 放入 `systemd-run --unit=talos-ota-...` 独立瞬态单元执行（刻意不传 CentOS 7 不支持的 `--no-block` 参数；无 systemd 时回退至 `nohup setsid`），并支持启动失败时从 `${BIN_PATH}.bak` 自动回滚。
3. **合规下载与强完整性校验**：内置 `CommandGuard` 拦截 `curl ... | sh`，因此必须先 `curl -fsSLk -o /tmp/talos-agent.new`，完成 `sha256sum -c -` 与 `--version` 校验后再替换；已匹配目标 `SHA256` 且未处于 `deleted` 状态的节点会自动 `SKIP`。

---

## 二、常见升级故障排查

| 现象 / 报错 | 常见原因 | 处理方式 |
| :--- | :--- | :--- |
| `dial server: context deadline exceeded` | ① `server_addr` 误写成 HTTP 端口 `50050`/`30050` 或未带端口号；② 跨网段防火墙/安全组未放通 `50052`/`30052` | 将 `server_addr` 改为 `<ip>:50052`（或 K8s NodePort `30052`），用 `timeout 3 bash -c '</dev/tcp/<ip>/30052'` 确认端口连通 |
| `rpc error: code = Unauthenticated` | Agent 与 Server 的 `auth_token` 不一致 | 核对 `/etc/talos/agent.toml` 中的 `auth_token` 与服务端 `server.toml` `[security].auth_token` |
| 老系统 `curl` 报证书过期（如 CentOS 7 / Ubuntu 18.04） | 宿主机 CA 证书包过旧 | 下载命令使用 `curl -fsSLk` 并紧跟 `sha256sum -c -` 强校验文件哈希（[scripts/rollout-agents.py](../scripts/rollout-agents.py) 已内置） |
| 替换正在运行的 `talos-agent` 报错 `Text file busy` | 直接使用了 `cp` 覆盖运行中的二进制文件 | 先 `systemctl stop talos-agent` 再使用 `mv -f` 原子替换（或先 `mv` 替换后再重启） |
| 更新不彻底（`readlink /proc/$PPID/exe` 带 `(deleted)`） | 替换文件后未重启 `talos-agent` 进程 | 检查并重启 `systemctl restart talos-agent` |
