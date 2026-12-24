package api

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultAgentVersion = "2.0.0"

var (
	supportedAgentArches = []string{"amd64", "arm64"}
	safeHTTPURLRe        = regexp.MustCompile(`^https?://[A-Za-z0-9._:/\[\]-]+$`)
	safeHostPortRe       = regexp.MustCompile(`^[A-Za-z0-9._:\[\]-]+$`)
	safeURLPathRe        = regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`)
	safeHexSHA256Re      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type cachedAgentBinary struct {
	Arch    string
	Path    string
	Size    int64
	ModTime time.Time
	SHA256  string
}

type agentBinaryCatalog struct {
	configuredDir string
	mu            sync.RWMutex
	cache         map[string]cachedAgentBinary
}

func newAgentBinaryCatalog(configuredDir string) *agentBinaryCatalog {
	return &agentBinaryCatalog{
		configuredDir: strings.TrimSpace(configuredDir),
		cache:         make(map[string]cachedAgentBinary),
	}
}

func (c *agentBinaryCatalog) candidateDirs() []string {
	var dirs []string
	seen := make(map[string]struct{})
	add := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			return
		}
		cleaned := filepath.Clean(dir)
		if _, ok := seen[cleaned]; !ok {
			seen[cleaned] = struct{}{}
			dirs = append(dirs, cleaned)
		}
	}

	if c.configuredDir != "" {
		add(c.configuredDir)
		return dirs
	}
	if exe, err := os.Executable(); err == nil && exe != "" {
		add(filepath.Join(filepath.Dir(exe), "agents"))
	}
	add("/opt/talos/agents")
	add("build/agents")
	add("agents")
	return dirs
}

func (c *agentBinaryCatalog) lookup(arch string) (cachedAgentBinary, bool) {
	if !isSupportedAgentArch(arch) {
		return cachedAgentBinary{}, false
	}
	fileName := "talos-agent-linux-" + arch
	var foundPath string
	var info os.FileInfo
	for _, dir := range c.candidateDirs() {
		p := filepath.Join(dir, fileName)
		st, err := os.Stat(p)
		if err == nil && !st.IsDir() && st.Size() > 0 {
			foundPath = p
			info = st
			break
		}
	}
	if foundPath == "" || info == nil {
		c.mu.Lock()
		delete(c.cache, arch)
		c.mu.Unlock()
		return cachedAgentBinary{}, false
	}

	c.mu.RLock()
	cached, ok := c.cache[arch]
	c.mu.RUnlock()
	if ok && cached.Path == foundPath && cached.Size == info.Size() && cached.ModTime.Equal(info.ModTime()) {
		return cached, true
	}

	sum, err := computeFileSHA256(foundPath)
	if err != nil {
		return cachedAgentBinary{}, false
	}
	entry := cachedAgentBinary{
		Arch:    arch,
		Path:    foundPath,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		SHA256:  sum,
	}
	c.mu.Lock()
	c.cache[arch] = entry
	c.mu.Unlock()
	return entry, true
}

func (c *agentBinaryCatalog) snapshot() ([]string, map[string]string, map[string]int64) {
	arches := make([]string, 0, len(supportedAgentArches))
	checksums := make(map[string]string, len(supportedAgentArches))
	sizes := make(map[string]int64, len(supportedAgentArches))
	for _, arch := range supportedAgentArches {
		if entry, ok := c.lookup(arch); ok {
			arches = append(arches, arch)
			checksums[arch] = entry.SHA256
			sizes[arch] = entry.Size
		}
	}
	sort.Strings(arches)
	return arches, checksums, sizes
}

func isSupportedAgentArch(arch string) bool {
	return arch == "amd64" || arch == "arm64"
}

func computeFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func normalizeDownloadBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" || !safeHTTPURLRe.MatchString(trimmed) {
		return ""
	}
	return trimmed
}

func normalizeGRPCAddr(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "://") || !safeHostPortRe.MatchString(trimmed) {
		return ""
	}
	host, port, err := net.SplitHostPort(trimmed)
	if err != nil || strings.TrimSpace(host) == "" {
		return ""
	}
	p, err := strconv.Atoi(port)
	if err != nil || p <= 0 || p > 65535 {
		return ""
	}
	return trimmed
}

func normalizeURLPath(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !safeURLPathRe.MatchString(trimmed) || strings.Contains(trimmed, "..") {
		return fallback
	}
	return strings.TrimRight(trimmed, "/")
}

func parsePortFromListenAddr(addr string, fallback int) int {
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return fallback
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p <= 0 || p > 65535 {
		return fallback
	}
	return p
}

func extractRequestHost(r *http.Request) string {
	host := strings.TrimSpace(r.Header.Get("X-Forwarded-Host"))
	if idx := strings.Index(host, ","); idx >= 0 {
		host = strings.TrimSpace(host[:idx])
	}
	if host == "" {
		host = strings.TrimSpace(r.Host)
	}
	return host
}

func extractRequestOrigin(r *http.Request) string {
	host := extractRequestHost(r)
	if host == "" {
		return ""
	}
	proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto"))
	if idx := strings.Index(proto, ","); idx >= 0 {
		proto = strings.TrimSpace(proto[:idx])
	}
	proto = strings.ToLower(proto)
	if proto != "http" && proto != "https" {
		if r.TLS != nil {
			proto = "https"
		} else {
			proto = "http"
		}
	}
	return normalizeDownloadBaseURL(proto + "://" + host)
}

func (h *Handler) resolveDefaultDownloadBase(r *http.Request) string {
	if configured := normalizeDownloadBaseURL(h.cfg.AgentInstall.PublicDownloadURL); configured != "" {
		return configured
	}
	return extractRequestOrigin(r)
}

func (h *Handler) resolveDefaultGRPCAddr(r *http.Request) string {
	if configured := normalizeGRPCAddr(h.cfg.AgentInstall.PublicGRPCAddr); configured != "" {
		return configured
	}
	grpcPort := parsePortFromListenAddr(h.cfg.GRPCAddr, 50052)
	reqHost := extractRequestHost(r)
	if reqHost == "" {
		return ""
	}
	hostname := reqHost
	if splitHost, _, err := net.SplitHostPort(reqHost); err == nil {
		hostname = splitHost
	}
	hostname = strings.Trim(hostname, "[]")
	if hostname == "" {
		return ""
	}
	return normalizeGRPCAddr(net.JoinHostPort(hostname, strconv.Itoa(grpcPort)))
}

type agentInstallInfoResponse struct {
	AgentVersion        string            `json:"agent_version"`
	Bundled             bool              `json:"bundled"`
	BundledArches       []string          `json:"bundled_arches"`
	Checksums           map[string]string `json:"checksums"`
	BinarySizes         map[string]int64  `json:"binary_sizes"`
	DefaultGRPCAddr     string            `json:"default_grpc_addr"`
	GRPCPort            int               `json:"grpc_port"`
	DefaultDownloadBase string            `json:"default_download_base"`
	AuthTokenRequired   bool              `json:"auth_token_required"`
	AuthToken           string            `json:"auth_token,omitempty"`
	InstallScriptPath   string            `json:"install_script_path"`
	DownloadPath        string            `json:"download_path"`
}

func (h *Handler) handleAgentInstallInfo(w http.ResponseWriter, r *http.Request) {
	arches, checksums, sizes := h.binaries.snapshot()
	authRequired := strings.TrimSpace(h.cfg.Security.AuthToken) != ""
	// Security invariant: only expose auth_token over install-info when HTTP API Key
	// authentication is actively enforced on talos-server.
	exposedAuthToken := ""
	if authRequired && strings.TrimSpace(h.cfg.Security.APIKey) != "" {
		exposedAuthToken = strings.TrimSpace(h.cfg.Security.AuthToken)
	}

	writeJSON(w, http.StatusOK, agentInstallInfoResponse{
		AgentVersion:        defaultAgentVersion,
		Bundled:             len(arches) > 0,
		BundledArches:       arches,
		Checksums:           checksums,
		BinarySizes:         sizes,
		DefaultGRPCAddr:     h.resolveDefaultGRPCAddr(r),
		GRPCPort:            parsePortFromListenAddr(h.cfg.GRPCAddr, 50052),
		DefaultDownloadBase: h.resolveDefaultDownloadBase(r),
		AuthTokenRequired:   authRequired,
		AuthToken:           exposedAuthToken,
		InstallScriptPath:   "/api/v1/agents/install.sh",
		DownloadPath:        "/api/v1/agents/download",
	})
}

func (h *Handler) handleAgentDownload(w http.ResponseWriter, r *http.Request) {
	arch := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("arch")))
	if arch == "" {
		arch = "amd64"
	}
	if !isSupportedAgentArch(arch) {
		writeError(w, http.StatusBadRequest, "unsupported arch: expected amd64 or arm64")
		return
	}

	entry, ok := h.binaries.lookup(arch)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Sprintf("bundled talos-agent binary for linux/%s not found", arch))
		return
	}

	checksumQuery := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("checksum")))
	if checksumQuery == "1" || checksumQuery == "true" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "%s  talos-agent-linux-%s\n", entry.SHA256, arch)
		return
	}

	f, err := os.Open(entry.Path)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to open bundled agent binary")
		return
	}
	defer f.Close()

	fileName := "talos-agent-linux-" + arch
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, fileName))
	w.Header().Set("X-Content-SHA256", entry.SHA256)
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, r, fileName, entry.ModTime, f)
}

func (h *Handler) handleAgentInstallScript(w http.ResponseWriter, r *http.Request) {
	arches, checksums, _ := h.binaries.snapshot()
	defaultGRPC := h.resolveDefaultGRPCAddr(r)
	defaultDownloadBase := h.resolveDefaultDownloadBase(r)
	downloadPath := normalizeURLPath(r.Header.Get("X-Talos-Download-Path"), "/api/v1/agents/download")
	shaAMD64 := ""
	if v := checksums["amd64"]; safeHexSHA256Re.MatchString(v) {
		shaAMD64 = v
	}
	shaARM64 := ""
	if v := checksums["arm64"]; safeHexSHA256Re.MatchString(v) {
		shaARM64 = v
	}

	script := renderAgentInstallScript(agentInstallScriptParams{
		Version:             defaultAgentVersion,
		BundledArches:       strings.Join(arches, ","),
		DefaultGRPCAddr:     defaultGRPC,
		DefaultDownloadBase: defaultDownloadBase,
		DefaultDownloadPath: downloadPath,
		SHA256AMD64:         shaAMD64,
		SHA256ARM64:         shaARM64,
	})

	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, script)
}

type agentInstallScriptParams struct {
	Version             string
	BundledArches       string
	DefaultGRPCAddr     string
	DefaultDownloadBase string
	DefaultDownloadPath string
	SHA256AMD64         string
	SHA256ARM64         string
}

func renderAgentInstallScript(p agentInstallScriptParams) string {
	// Every interpolated value is strictly constrained to [A-Za-z0-9._:/[\],-]
	// and emitted inside single quotes so shell injection is impossible.
	var sb strings.Builder
	sb.WriteString(`#!/usr/bin/env bash
# Talos 2.0 Agent one-click installer, rendered by talos-server (secret-free).
#
#   curl -sSfL '<base>/api/v1/agents/install.sh' | sudo bash -s -- --server '<host>:50052'
#   curl -sSfL '<base>/api/v1/agents/install.sh' | sudo bash -s -- --server '<host>:50052' --token '<auth_token>' --force
#
# Flags REQUIRE the ` + "`bash -s --`" + ` form; plain ` + "`| sudo bash --force`" + ` silently drops them.
# This script never reads from stdin (when piped, stdin IS the script).
set -euo pipefail

# --- rendered by talos-server (safe single-quoted allowlisted values) --------
AGENT_VERSION='`)
	sb.WriteString(p.Version)
	sb.WriteString(`'
BUNDLED_ARCHES='`)
	sb.WriteString(p.BundledArches)
	sb.WriteString(`'
DEFAULT_GRPC_ADDR='`)
	sb.WriteString(p.DefaultGRPCAddr)
	sb.WriteString(`'
DOWNLOAD_BASE='`)
	sb.WriteString(p.DefaultDownloadBase)
	sb.WriteString(`'
DOWNLOAD_PATH='`)
	sb.WriteString(p.DefaultDownloadPath)
	sb.WriteString(`'
SHA256_AMD64='`)
	sb.WriteString(p.SHA256AMD64)
	sb.WriteString(`'
SHA256_ARM64='`)
	sb.WriteString(p.SHA256ARM64)
	sb.WriteString(`'
# -----------------------------------------------------------------------------

SERVER_ADDR=""
AUTH_TOKEN=""
NODE_ID=""
HOST_NAME=""
INSTALL_DIR="/usr/local/talos"
CONF_DIR="/etc/talos"
STATE_DIR="/var/lib/talos"
LOCAL_API_ADDR="127.0.0.1:50051"
ARCH_OVERRIDE=""
INSECURE=0
FORCE=0
RESET_CONFIG=0
CONFIG_WRITTEN=0
LABELS=()

log()  { printf '\033[0;32m[talos-agent]\033[0m %s\n' "$*"; }
warn() { printf '\033[0;33m[talos-agent]\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[0;31m[talos-agent] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

usage() {
    cat <<'USAGE'
Usage: curl -sSfL <url>/install.sh | sudo bash -s -- [options]

  --server <host:port>      Talos Server gRPC address (e.g. 10.0.0.10:30052).
  --download-base <url>     HTTP/HTTPS base URL serving the talos-agent binary.
  --token <auth_token>      Cluster auth_token matching server.toml [security].auth_token.
  --node-id <id>            Optional explicit node_id (default: auto-generated).
  --hostname <name>         Optional display hostname override.
  --label <key=value>       Attach node label (repeatable, e.g. --label env=prod).
  --arch <amd64|arm64>      Override architecture auto-detection.
  --install-dir <path>      Binary install directory (default: /usr/local/talos).
  --conf-dir <path>         Config directory containing agent.toml (default: /etc/talos).
  --state-dir <path>        Persistent state directory (default: /var/lib/talos).
  --local-api <addr|none>   Local read-only API bind address (default: 127.0.0.1:50051).
  --insecure                Skip TLS certificate verification (for legacy CentOS 7 / Ubuntu 18.04 CA bundles; SHA-256 is still verified).
  --force                   Reinstall or upgrade over an existing installation.
  --reset-config            With --force: back up and regenerate agent.toml.
  -h, --help                Show this help.
USAGE
}

need_value() { [ "$2" -ge 2 ] || die "$1 requires a value (use --help)"; }

while [ $# -gt 0 ]; do
    case "$1" in
        --server) need_value "$1" $#; SERVER_ADDR="$2"; shift 2 ;;
        --download-base) need_value "$1" $#; DOWNLOAD_BASE="$2"; shift 2 ;;
        --token) need_value "$1" $#; AUTH_TOKEN="$2"; shift 2 ;;
        --node-id) need_value "$1" $#; NODE_ID="$2"; shift 2 ;;
        --hostname) need_value "$1" $#; HOST_NAME="$2"; shift 2 ;;
        --label)
            need_value "$1" $#
            case "$2" in
                *=*) LABELS+=("$2") ;;
                *) die "--label expects key=value" ;;
            esac
            shift 2 ;;
        --arch) need_value "$1" $#; ARCH_OVERRIDE="$2"; shift 2 ;;
        --install-dir) need_value "$1" $#; INSTALL_DIR="$2"; shift 2 ;;
        --conf-dir) need_value "$1" $#; CONF_DIR="$2"; shift 2 ;;
        --state-dir) need_value "$1" $#; STATE_DIR="$2"; shift 2 ;;
        --local-api)
            need_value "$1" $#
            if [ "$2" = "none" ] || [ "$2" = "off" ]; then
                LOCAL_API_ADDR=""
            else
                LOCAL_API_ADDR="$2"
            fi
            shift 2 ;;
        --insecure) INSECURE=1; shift ;;
        --force) FORCE=1; shift ;;
        --reset-config) RESET_CONFIG=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (use --help)" ;;
    esac
done

# ---------------------------------------------------------------- preflight --
[ "$(id -u)" -eq 0 ] || die "must run as root (prefix with sudo)"
[ "$(uname -s)" = "Linux" ] || die "this installer supports Linux only"

abs_dir() {
    local d="$1"
    [ -n "$d" ] || die "directory path must not be empty"
    case "$d" in
        /*) ;;
        *) d="$PWD/$d" ;;
    esac
    printf '%s' "${d%/}"
}

INSTALL_DIR="$(abs_dir "$INSTALL_DIR")"
CONF_DIR="$(abs_dir "$CONF_DIR")"
STATE_DIR="$(abs_dir "$STATE_DIR")"

SERVER_ADDR="${SERVER_ADDR:-$DEFAULT_GRPC_ADDR}"
[ -n "$SERVER_ADDR" ] || die "Talos Server gRPC address is required; pass --server <host:port>"
case "$SERVER_ADDR" in
    http://*|https://*)
        die "--server expects gRPC host:port (e.g. 10.0.0.10:30052), not an HTTP URL"
        ;;
esac
printf '%s' "$SERVER_ADDR" | grep -Eq '^[][A-Za-z0-9._-]+:[0-9]{1,5}$' \
    || die "invalid --server '$SERVER_ADDR' (expected host:port)"

DOWNLOAD_BASE="${DOWNLOAD_BASE%/}"
[ -n "$DOWNLOAD_BASE" ] || die "--download-base is required to download talos-agent"
printf '%s' "$DOWNLOAD_BASE" | grep -Eq '^https?://[][A-Za-z0-9._:/-]+$' \
    || die "invalid --download-base '$DOWNLOAD_BASE'"

if [ -n "$ARCH_OVERRIDE" ]; then
    ARCH="$ARCH_OVERRIDE"
else
    case "$(uname -m)" in
        x86_64|amd64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        *) die "unsupported architecture $(uname -m) (supported: amd64, arm64)" ;;
    esac
fi
case "$ARCH" in
    amd64|arm64) ;;
    *) die "unsupported --arch '$ARCH' (expected amd64 or arm64)" ;;
esac

if command -v curl >/dev/null 2>&1; then
    DL() {
        if [ "$INSECURE" -eq 1 ]; then
            curl -fsSLk --connect-timeout 10 --max-time 120 "$1" -o "$2"
        else
            curl -fsSL --connect-timeout 10 --max-time 120 "$1" -o "$2"
        fi
    }
    DL_TEXT() {
        if [ "$INSECURE" -eq 1 ]; then
            curl -fsSLk --connect-timeout 10 --max-time 30 "$1"
        else
            curl -fsSL --connect-timeout 10 --max-time 30 "$1"
        fi
    }
elif command -v wget >/dev/null 2>&1; then
    DL() {
        if [ "$INSECURE" -eq 1 ]; then
            wget --no-check-certificate -qO "$2" "$1"
        else
            wget -qO "$2" "$1"
        fi
    }
    DL_TEXT() {
        if [ "$INSECURE" -eq 1 ]; then
            wget --no-check-certificate -qO- "$1"
        else
            wget -qO- "$1"
        fi
    }
else
    die "neither curl nor wget found; install one and retry"
fi

LOCK="/var/run/.talos-agent-install.lock"
mkdir "$LOCK" 2>/dev/null || die "another talos-agent install is in progress ($LOCK); remove if stale"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"; rmdir "$LOCK" 2>/dev/null || true' EXIT

BIN_PATH="$INSTALL_DIR/talos-agent"
CFG_PATH="$CONF_DIR/agent.toml"

# ------------------------------------------------------ idempotence gate -----
if [ -x "$BIN_PATH" ] && [ -f "$CFG_PATH" ] && [ "$FORCE" -eq 0 ]; then
    if grep -qF "server_addr = \"${SERVER_ADDR}\"" "$CFG_PATH"; then
        log "talos-agent is already installed at $BIN_PATH and reports to $SERVER_ADDR"
        if command -v systemctl >/dev/null 2>&1; then
            systemctl is-active --quiet talos-agent \
                && log "service talos-agent is running; nothing to do" \
                || warn "service talos-agent is NOT running; start with: systemctl start talos-agent"
        fi
        exit 0
    fi
    warn "existing talos-agent installation detected ($BIN_PATH / $CFG_PATH)"
    warn "current config: $(grep -m1 '^server_addr' "$CFG_PATH" || echo unknown)"
    die "refusing to overwrite; rerun with --force (add --reset-config to also regenerate agent.toml)"
fi

# ------------------------------------------------------------- download ------
case "$DOWNLOAD_BASE" in
    */download)
        DOWNLOAD_URL="${DOWNLOAD_BASE}?arch=${ARCH}"
        ;;
    */api/v1/talos/agent|*/api/v1/agents)
        DOWNLOAD_URL="${DOWNLOAD_BASE}/download?arch=${ARCH}"
        ;;
    *)
        DOWNLOAD_URL="${DOWNLOAD_BASE}${DOWNLOAD_PATH}?arch=${ARCH}"
        ;;
esac

BIN_TMP="$TMP/talos-agent"
log "downloading talos-agent v${AGENT_VERSION} (linux/${ARCH}) from ${DOWNLOAD_URL}"
DL "$DOWNLOAD_URL" "$BIN_TMP" \
    || die "download failed from ${DOWNLOAD_URL}; check network connectivity, --download-base, or pass --insecure on legacy CA systems"
[ -s "$BIN_TMP" ] || die "downloaded binary is empty"

EXPECTED_SHA=""
if [ "$ARCH" = "amd64" ]; then
    EXPECTED_SHA="$SHA256_AMD64"
elif [ "$ARCH" = "arm64" ]; then
    EXPECTED_SHA="$SHA256_ARM64"
fi
if [ -z "$EXPECTED_SHA" ]; then
    RAW_SUM="$(DL_TEXT "${DOWNLOAD_URL}&checksum=1" 2>/dev/null || true)"
    CANDIDATE_SHA="$(printf '%s' "$RAW_SUM" | awk '{print $1}')"
    if printf '%s' "$CANDIDATE_SHA" | grep -Eq '^[0-9a-fA-F]{64}$'; then
        EXPECTED_SHA="$(printf '%s' "$CANDIDATE_SHA" | tr 'A-F' 'a-f')"
    fi
fi

if [ -n "$EXPECTED_SHA" ]; then
    if command -v sha256sum >/dev/null 2>&1; then
        ACTUAL_SHA="$(sha256sum "$BIN_TMP" | awk '{print $1}')"
    elif command -v shasum >/dev/null 2>&1; then
        ACTUAL_SHA="$(shasum -a 256 "$BIN_TMP" | awk '{print $1}')"
    else
        die "sha256sum/shasum not found; cannot verify binary integrity"
    fi
    [ "$ACTUAL_SHA" = "$EXPECTED_SHA" ] \
        || die "SHA-256 mismatch: expected ${EXPECTED_SHA}, got ${ACTUAL_SHA}"
    log "SHA-256 verified (${ACTUAL_SHA:0:12}...)"
else
    warn "checksum unavailable from server; skipping SHA-256 verification"
fi

chmod 0755 "$BIN_TMP"
"$BIN_TMP" --version || die "downloaded binary failed sanity check (--version)"

# -------------------------------------------------------------- install ------
mkdir -p "$INSTALL_DIR" "$CONF_DIR" "$STATE_DIR"

if command -v systemctl >/dev/null 2>&1 && systemctl list-unit-files talos-agent.service >/dev/null 2>&1; then
    systemctl stop talos-agent >/dev/null 2>&1 || true
fi
pkill -TERM -x talos-agent >/dev/null 2>&1 || true
sleep 1

if [ -x "$BIN_PATH" ]; then
    cp -af "$BIN_PATH" "${BIN_PATH}.bak"
fi
mv -f "$BIN_TMP" "$BIN_PATH"
chmod 0755 "$BIN_PATH"

toml_escape() {
    case "$1" in
        *$'\n'*|*$'\r'*) die "configuration value must not contain newlines" ;;
    esac
    printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

WRITE_CFG=0
if [ ! -f "$CFG_PATH" ]; then
    WRITE_CFG=1
elif [ "$FORCE" -eq 1 ] && [ "$RESET_CONFIG" -eq 1 ]; then
    BACKUP_CFG="${CFG_PATH}.bak.$(date +%Y%m%d%H%M%S)"
    cp -af "$CFG_PATH" "$BACKUP_CFG"
    log "existing configuration backed up to $BACKUP_CFG"
    WRITE_CFG=1
fi

if [ "$WRITE_CFG" -eq 1 ]; then
    ESC_NODE_ID="$(toml_escape "$NODE_ID")"
    ESC_HOST_NAME="$(toml_escape "$HOST_NAME")"
    ESC_SERVER_ADDR="$(toml_escape "$SERVER_ADDR")"
    ESC_LOCAL_API="$(toml_escape "$LOCAL_API_ADDR")"
    ESC_STATE_DIR="$(toml_escape "$STATE_DIR")"
    ESC_AUTH_TOKEN="$(toml_escape "$AUTH_TOKEN")"

    CFG_TMP="$TMP/agent.toml"
    {
        printf '# Generated by Talos 2.0 one-click installer\n'
        printf 'node_id = "%s"\n' "$ESC_NODE_ID"
        printf 'host_name = "%s"\n' "$ESC_HOST_NAME"
        printf 'server_addr = "%s"\n' "$ESC_SERVER_ADDR"
        printf 'local_api_addr = "%s"\n' "$ESC_LOCAL_API"
        printf 'state_dir = "%s"\n' "$ESC_STATE_DIR"
        printf 'collect_interval_sec = 10\n'
        printf 'check_interval_sec = 10\n'
        printf 'default_task_timeout_sec = 60\n'
        printf 'event_buffer_size = 256\n'
        printf 'auth_token = "%s"\n' "$ESC_AUTH_TOKEN"
        printf 'blocked_cmd_patterns = []\n'
        if [ "${#LABELS[@]}" -gt 0 ]; then
            printf '\n[labels]\n'
            for kv in "${LABELS[@]}"; do
                k="${kv%%=*}"
                v="${kv#*=}"
                printf '%s' "$k" | grep -Eq '^[A-Za-z0-9_.-]+$' \
                    || die "invalid label key '$k' (allowed: A-Za-z0-9_.-)"
                printf '"%s" = "%s"\n' "$k" "$(toml_escape "$v")"
            done
        fi
    } > "$CFG_TMP"
    chmod 0600 "$CFG_TMP"
    mv -f "$CFG_TMP" "$CFG_PATH"
    CONFIG_WRITTEN=1
    log "wrote configuration to $CFG_PATH (mode 0600)"
else
    warn "preserved existing configuration at $CFG_PATH (use --force --reset-config to regenerate)"
fi

# --------------------------------------------------------------- service -----
if command -v systemctl >/dev/null 2>&1; then
    UNIT_PATH="/etc/systemd/system/talos-agent.service"
    cat > "$UNIT_PATH" <<EOF
[Unit]
Description=Talos Infrastructure Self-Healing Agent
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=${BIN_PATH} run -cd ${CONF_DIR}
WorkingDirectory=${INSTALL_DIR}
Restart=always
RestartSec=5
SuccessExitStatus=0
LimitNOFILE=65536
StandardOutput=journal
StandardError=journal
SyslogIdentifier=talos-agent

[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable talos-agent >/dev/null 2>&1 || true
    systemctl restart talos-agent
    sleep 2
    systemctl is-active --quiet talos-agent \
        || die "talos-agent service did not start; inspect with: journalctl -u talos-agent -n 50 --no-pager"
    log "systemd service talos-agent is active"
else
    warn "systemd not found; launching talos-agent with nohup"
    mkdir -p "$CONF_DIR/logs"
    nohup "$BIN_PATH" run -cd "$CONF_DIR" >> "$CONF_DIR/logs/agent.log" 2>&1 &
    sleep 2
    kill -0 $! 2>/dev/null || die "talos-agent failed to start; inspect $CONF_DIR/logs/agent.log"
    log "talos-agent started in background (pid $!)"
fi

if [ -n "$LOCAL_API_ADDR" ] && command -v curl >/dev/null 2>&1; then
    sleep 1
    HEALTH="$(curl -fsS --max-time 3 "http://${LOCAL_API_ADDR}/healthz" 2>/dev/null || true)"
    if [ -n "$HEALTH" ]; then
        log "local healthz: $HEALTH"
    fi
fi

if [ "$CONFIG_WRITTEN" -eq 1 ]; then
    log "installed talos-agent v${AGENT_VERSION} to ${BIN_PATH}, connecting to ${SERVER_ADDR}"
else
    log "upgraded talos-agent v${AGENT_VERSION} at ${BIN_PATH} (existing config preserved)"
fi
log "this host should appear in Talos within ~5 seconds."
`)
	return sb.String()
}
