package api

import (
	"Talos/internal/server/store"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

const discoveryProbeScript = `set +e
echo "===TALOS_PORTS==="
if command -v ss >/dev/null 2>&1; then
  ss -ltnp 2>/dev/null
elif command -v netstat >/dev/null 2>&1; then
  netstat -ltnp 2>/dev/null
fi

echo "===TALOS_SYSTEMD==="
if command -v systemctl >/dev/null 2>&1; then
  UNITS=$(systemctl list-units --type=service --state=running --no-pager --no-legend --plain 2>/dev/null | awk '{print $1}' | head -n 120)
  if [ -n "$UNITS" ]; then
    systemctl show --no-pager -p Id -p Description -p MainPID -p ExecMainPID -p WorkingDirectory -p User -p ExecStart $UNITS 2>/dev/null
  fi
fi

echo "===TALOS_DOCKER==="
if command -v docker >/dev/null 2>&1; then
  docker ps --no-trunc --format '{{.ID}}|{{.Names}}|{{.Image}}|{{.Status}}|{{.Ports}}' 2>/dev/null
fi

echo "===TALOS_PROCS==="
PIDS=""
if command -v ss >/dev/null 2>&1; then
  PIDS=$(ss -ltnp 2>/dev/null | grep -oE 'pid=[0-9]+' | cut -d= -f2 | sort -u | head -n 120)
  if [ -z "$PIDS" ]; then
    PIDS=$(ss -ltnp 2>/dev/null | sed -n 's/.*users:(("[^"]*",\([0-9][0-9]*\),.*/\1/p' | sort -u | head -n 120)
  fi
elif command -v netstat >/dev/null 2>&1; then
  PIDS=$(netstat -ltnp 2>/dev/null | awk '{print $7}' | grep -oE '^[0-9]+' | sort -u | head -n 120)
fi

for pid in $PIDS; do
  [ -d "/proc/$pid" ] || continue
  ppid=$(awk '/^PPid:/ {print $2; exit}' "/proc/$pid/status" 2>/dev/null)
  uid=$(awk '/^Uid:/ {print $2; exit}' "/proc/$pid/status" 2>/dev/null)
  user=$(awk -F: -v u="$uid" '$3 == u {print $1; exit}' /etc/passwd 2>/dev/null)
  [ -n "$user" ] || user="$uid"
  comm=$(tr '\r\n|' '   ' < "/proc/$pid/comm" 2>/dev/null)
  cwd=$(readlink "/proc/$pid/cwd" 2>/dev/null | tr '\r\n|' '   ')
  cmdline=$(tr '\0\r\n|' '    ' < "/proc/$pid/cmdline" 2>/dev/null | cut -c1-512)
  unit=$(grep -oE '[A-Za-z0-9@_.:-]+\.service' "/proc/$pid/cgroup" 2>/dev/null | head -n 1)
  docker_id=$(sed -nE 's/.*(docker-|docker\/|cri-containerd-|containerd\/)([0-9a-f]{12,64}).*/\2/p' "/proc/$pid/cgroup" 2>/dev/null | head -n 1)
  hints=""
  if [ -n "$cwd" ] && [ -d "$cwd" ] && [ "$cwd" != "/" ]; then
    for s in restart.sh start.sh run.sh; do
      if [ -f "$cwd/$s" ]; then
        if [ -n "$hints" ]; then hints="$hints,$s"; else hints="$s"; fi
      fi
    done
  fi
  printf '%s|%s|%s|%s|%s|%s|%s|%s|%s\n' "$pid" "$ppid" "$user" "$comm" "$cwd" "$unit" "$docker_id" "$hints" "$cmdline"
done
`

// DiscoveredService represents a live service candidate analyzed on an online node.
type DiscoveredService struct {
	Key                   string        `json:"key"`
	Name                  string        `json:"name"`
	Category              string        `json:"category"` // business | middleware | system
	Source                string        `json:"source"`   // systemd | docker | process | port
	Summary               string        `json:"summary"`
	Detail                string        `json:"detail"`
	Ports                 []int32       `json:"ports"`
	PIDs                  []int32       `json:"pids"`
	User                  string        `json:"user,omitempty"`
	Cwd                   string        `json:"cwd,omitempty"`
	HintScripts           []string      `json:"hint_scripts,omitempty"`
	AlreadyMonitored      bool          `json:"already_monitored"`
	MatchedServiceID      uint64        `json:"matched_service_id,omitempty"`
	MatchedServiceName    string        `json:"matched_service_name,omitempty"`
	MatchedServiceEnabled *bool         `json:"matched_service_enabled,omitempty"`
	ExistingServiceID     uint64        `json:"existing_service_id,omitempty"`
	ExistingServiceName   string        `json:"existing_service_name,omitempty"`
	SuggestedAction       string        `json:"suggested_action"` // create | bind_existing | monitored
	SuggestedService      store.Service `json:"suggested_service"`
}

// DiscoverNodeServicesResponse wraps the live service analysis result for a node.
type DiscoverNodeServicesResponse struct {
	NodeID       string              `json:"node_id"`
	Hostname     string              `json:"hostname"`
	PrimaryIP    string              `json:"primary_ip"`
	DefaultEnv   string              `json:"default_env"`
	AnalyzedAt   string              `json:"analyzed_at"`
	FallbackUsed bool                `json:"fallback_used,omitempty"`
	Warnings     []string            `json:"warnings,omitempty"`
	Services     []DiscoveredService `json:"services"`
}

// QuickMonitorItem describes one user-confirmed discovered service to monitor.
type QuickMonitorItem struct {
	Mode              string        `json:"mode"` // create | bind_existing
	ExistingServiceID uint64        `json:"existing_service_id,omitempty"`
	Service           store.Service `json:"service"`
}

// QuickMonitorRequest batches creation and/or binding of discovered services for one node.
type QuickMonitorRequest struct {
	Items []QuickMonitorItem `json:"items"`
}

// QuickMonitorItemResult reports the exact outcome for one item in QuickMonitorRequest.
type QuickMonitorItemResult struct {
	Index       int    `json:"index"`
	Mode        string `json:"mode"`
	Status      string `json:"status"` // created | bound | already_bound | error
	ServiceID   uint64 `json:"service_id,omitempty"`
	ServiceName string `json:"service_name"`
	Error       string `json:"error,omitempty"`
}

// QuickMonitorResponse summarizes the batch quick-monitor operation.
type QuickMonitorResponse struct {
	NodeID       string                   `json:"node_id"`
	CreatedCount int                      `json:"created_count"`
	BoundCount   int                      `json:"bound_count"`
	SkippedCount int                      `json:"skipped_count"`
	FailedCount  int                      `json:"failed_count"`
	Synced       bool                     `json:"synced"`
	Results      []QuickMonitorItemResult `json:"results"`
}

type parsedPortEntry struct {
	IP      string
	Port    int32
	PID     int32
	Process string
}

type parsedSystemdUnit struct {
	ID          string
	Description string
	MainPID     int32
	ExecMainPID int32
	WorkingDir  string
	User        string
	ExecStart   string
}

type parsedDockerContainer struct {
	ID        string
	Name      string
	Image     string
	Status    string
	PortsRaw  string
	HostPorts []int32
}

type parsedProcInfo struct {
	PID         int32
	PPID        int32
	User        string
	Comm        string
	Cwd         string
	Unit        string
	DockerID    string
	HintScripts []string
	Cmdline     string
}

type parsedDiscoverySnapshot struct {
	Ports      []parsedPortEntry
	Units      []parsedSystemdUnit
	Containers []parsedDockerContainer
	Procs      map[int32]parsedProcInfo
}

var (
	ssPIDRe        = regexp.MustCompile(`"([^"]+)"\s*,\s*(?:pid=)?(\d+)`)
	dockerPortRe   = regexp.MustCompile(`(?::|])(\d+)->\d+/tcp`)
	execStartArgRe = regexp.MustCompile(`argv\[\]=([^;\}]+)`)
	execStartPthRe = regexp.MustCompile(`path=([^;\s\}]+)`)
	jarNameRe      = regexp.MustCompile(`([^/\s]+\.jar)\b`)
	versionTailRe  = regexp.MustCompile(`[-_](?:v?\d+(?:\.\d+){1,3}|SNAPSHOT|RELEASE|final|prod|dev).*$`)
	sanitizeNameRe = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)
)

func (h *Handler) handleDiscoverNodeServices(w http.ResponseWriter, r *http.Request) {
	nodeID := strings.TrimSpace(r.PathValue("id"))
	node, err := h.repo.GetNode(r.Context(), nodeID)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "node not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !h.hub.IsNodeOnline(node.ID) {
		writeError(w, http.StatusBadRequest, "node is offline; service discovery requires an online agent")
		return
	}

	var storedPorts []parsedPortEntry
	if strings.TrimSpace(node.ListeningPortsJSON) != "" {
		var rawPorts []struct {
			Proto   string `json:"proto"`
			IP      string `json:"ip"`
			Port    int32  `json:"port"`
			PID     int32  `json:"pid"`
			Process string `json:"process"`
		}
		if err := json.Unmarshal([]byte(node.ListeningPortsJSON), &rawPorts); err == nil {
			for _, rp := range rawPorts {
				if strings.EqualFold(rp.Proto, "udp") || rp.Port <= 0 {
					continue
				}
				storedPorts = append(storedPorts, parsedPortEntry{
					IP:      rp.IP,
					Port:    rp.Port,
					PID:     rp.PID,
					Process: rp.Process,
				})
			}
		}
	}

	defaultEnv := inferNodeDefaultEnv(node.LabelsJSON)

	var snap parsedDiscoverySnapshot
	var warnings []string
	fallbackUsed := false

	taskRec, err := h.hub.DispatchTask(r.Context(), node.ID, discoveryProbeScript, "", "", 15, "discover", callerFromReq(r), false)
	if err != nil {
		fallbackUsed = true
		warnings = append(warnings, "实时探针派发失败，已降级使用节点已上报监听端口分析: "+err.Error())
		snap = parsedDiscoverySnapshot{Ports: storedPorts, Procs: map[int32]parsedProcInfo{}}
	} else {
		waitCtx, cancel := context.WithTimeout(r.Context(), 18*time.Second)
		defer cancel()
		doneRec, waitErr := h.hub.WaitTaskCompletion(waitCtx, taskRec.TaskID)
		if waitErr != nil {
			fallbackUsed = true
			warnings = append(warnings, "实时探针执行超时，已降级使用节点已上报监听端口分析: "+waitErr.Error())
			snap = parsedDiscoverySnapshot{Ports: storedPorts, Procs: map[int32]parsedProcInfo{}}
		} else {
			snap = parseDiscoveryOutput(doneRec.Output)
			if len(snap.Ports) == 0 && len(storedPorts) > 0 {
				snap.Ports = storedPorts
			}
			if doneRec.Status != "finished" && len(snap.Units) == 0 && len(snap.Containers) == 0 && len(snap.Procs) == 0 {
				fallbackUsed = true
				warnings = append(warnings, fmt.Sprintf("探针返回状态 %s (exit=%d)，已降级使用节点已上报端口", doneRec.Status, doneRec.ExitCode))
			}
		}
	}

	boundServices, err := h.repo.GetBoundServicesForNode(r.Context(), node.ID, node.PrimaryIP)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	allServices, err := h.repo.ListAllServices(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	discovered := buildDiscoveredServices(snap, defaultEnv, boundServices, allServices)
	writeJSON(w, http.StatusOK, DiscoverNodeServicesResponse{
		NodeID:       node.ID,
		Hostname:     node.Hostname,
		PrimaryIP:    node.PrimaryIP,
		DefaultEnv:   defaultEnv,
		AnalyzedAt:   time.Now().Format(time.RFC3339),
		FallbackUsed: fallbackUsed,
		Warnings:     warnings,
		Services:     discovered,
	})
}

func (h *Handler) handleQuickMonitorServices(w http.ResponseWriter, r *http.Request) {
	nodeID := strings.TrimSpace(r.PathValue("id"))
	node, err := h.repo.GetNode(r.Context(), nodeID)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "node not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var req QuickMonitorRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if len(req.Items) == 0 {
		writeError(w, http.StatusBadRequest, "items must not be empty")
		return
	}
	if len(req.Items) > 50 {
		writeError(w, http.StatusBadRequest, "too many items (max 50 per batch)")
		return
	}

	resp := QuickMonitorResponse{
		NodeID:  node.ID,
		Results: make([]QuickMonitorItemResult, 0, len(req.Items)),
	}
	needSync := false

	for idx, item := range req.Items {
		mode := strings.ToLower(strings.TrimSpace(item.Mode))
		if mode == "" {
			if item.ExistingServiceID > 0 {
				mode = "bind_existing"
			} else {
				mode = "create"
			}
		}

		switch mode {
		case "bind_existing":
			if item.ExistingServiceID == 0 {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceName: strings.TrimSpace(item.Service.Name),
					Error:       "existing_service_id is required for bind_existing",
				})
				continue
			}
			svc, getErr := h.repo.GetService(r.Context(), item.ExistingServiceID)
			if getErr != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceID:   item.ExistingServiceID,
					ServiceName: strings.TrimSpace(item.Service.Name),
					Error:       "target service not found",
				})
				continue
			}
			existingBindings, bindErr := h.repo.GetServiceBindings(r.Context(), svc.ID)
			if bindErr != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceID:   svc.ID,
					ServiceName: svc.Name,
					Error:       bindErr.Error(),
				})
				continue
			}
			alreadyBound := false
			for _, bid := range existingBindings {
				if bid == node.ID || (node.PrimaryIP != "" && bid == node.PrimaryIP) {
					alreadyBound = true
					break
				}
			}
			if alreadyBound {
				resp.SkippedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "already_bound",
					ServiceID:   svc.ID,
					ServiceName: svc.Name,
				})
				continue
			}
			merged := append(existingBindings, node.ID)
			if _, repErr := h.repo.ReplaceServiceBindings(r.Context(), svc.ID, merged); repErr != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceID:   svc.ID,
					ServiceName: svc.Name,
					Error:       repErr.Error(),
				})
				continue
			}
			needSync = true
			resp.BoundCount++
			resp.Results = append(resp.Results, QuickMonitorItemResult{
				Index:       idx,
				Mode:        mode,
				Status:      "bound",
				ServiceID:   svc.ID,
				ServiceName: svc.Name,
			})

		case "create":
			svc := item.Service
			svc.ID = 0
			svc.Name = strings.TrimSpace(svc.Name)
			svc.Env = strings.TrimSpace(svc.Env)
			if svc.Env == "" {
				svc.Env = inferNodeDefaultEnv(node.LabelsJSON)
			}
			if svc.CheckType == "" {
				svc.CheckType = "process"
			}
			if valErr := validateQuickMonitorService(svc); valErr != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceName: svc.Name,
					Error:       valErr.Error(),
				})
				continue
			}
			if err := h.repo.SaveService(r.Context(), &svc); err != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceName: svc.Name,
					Error:       err.Error(),
				})
				continue
			}
			if _, err := h.repo.ReplaceServiceBindings(r.Context(), svc.ID, []string{node.ID}); err != nil {
				resp.FailedCount++
				resp.Results = append(resp.Results, QuickMonitorItemResult{
					Index:       idx,
					Mode:        mode,
					Status:      "error",
					ServiceID:   svc.ID,
					ServiceName: svc.Name,
					Error:       "service created but binding failed: " + err.Error(),
				})
				continue
			}
			needSync = true
			resp.CreatedCount++
			resp.Results = append(resp.Results, QuickMonitorItemResult{
				Index:       idx,
				Mode:        mode,
				Status:      "created",
				ServiceID:   svc.ID,
				ServiceName: svc.Name,
			})

		default:
			resp.FailedCount++
			resp.Results = append(resp.Results, QuickMonitorItemResult{
				Index:       idx,
				Mode:        mode,
				Status:      "error",
				ServiceName: strings.TrimSpace(item.Service.Name),
				Error:       fmt.Sprintf("unsupported mode %q: expected create or bind_existing", mode),
			})
		}
	}

	if needSync {
		h.hub.SyncNodeServices(r.Context(), node.ID)
		resp.Synced = h.hub.IsNodeOnline(node.ID)
	}

	detail, _ := json.Marshal(map[string]any{
		"node_id":       node.ID,
		"created_count": resp.CreatedCount,
		"bound_count":   resp.BoundCount,
		"skipped_count": resp.SkippedCount,
		"failed_count":  resp.FailedCount,
		"synced":        resp.Synced,
	})
	_ = h.repo.CreateAuditLog(r.Context(), &store.AuditLog{
		Source:  "api",
		Actor:   callerFromReq(r),
		Action:  "quick_monitor_services",
		Target:  node.ID,
		Detail:  string(detail),
		Allowed: true,
	})

	writeJSON(w, http.StatusOK, resp)
}

func validateQuickMonitorService(svc store.Service) error {
	if svc.Name == "" {
		return fmt.Errorf("service name is required")
	}
	switch strings.ToLower(strings.TrimSpace(svc.CheckType)) {
	case "process":
		if strings.TrimSpace(svc.CmdlinePattern) == "" {
			return fmt.Errorf("cmdline_pattern is required for process check")
		}
	case "systemd":
		if strings.TrimSpace(svc.SystemdUnit) == "" {
			return fmt.Errorf("systemd_unit is required for systemd check")
		}
	case "docker":
		if strings.TrimSpace(svc.DockerContainer) == "" {
			return fmt.Errorf("docker_container is required for docker check")
		}
	case "port":
		if svc.Port <= 0 || svc.Port > 65535 {
			return fmt.Errorf("valid port (1-65535) is required for port check")
		}
	case "http":
		if strings.TrimSpace(svc.HTTPURL) == "" {
			return fmt.Errorf("http_url is required for http check")
		}
	case "script":
		if strings.TrimSpace(svc.CheckScript) == "" {
			return fmt.Errorf("check_script is required for script check")
		}
	default:
		return fmt.Errorf("unsupported check_type %q", svc.CheckType)
	}
	return nil
}

func inferNodeDefaultEnv(labelsJSON string) string {
	if strings.TrimSpace(labelsJSON) != "" {
		var labels map[string]any
		if err := json.Unmarshal([]byte(labelsJSON), &labels); err == nil {
			if raw, ok := labels["env"]; ok {
				if s := strings.TrimSpace(fmt.Sprint(raw)); s != "" && s != "<nil>" {
					return s
				}
			}
		}
	}
	return "prod"
}

func parseDiscoveryOutput(raw string) parsedDiscoverySnapshot {
	snap := parsedDiscoverySnapshot{
		Procs: make(map[int32]parsedProcInfo),
	}
	section := ""
	var currentUnit *parsedSystemdUnit
	flushUnit := func() {
		if currentUnit != nil && strings.TrimSpace(currentUnit.ID) != "" {
			snap.Units = append(snap.Units, *currentUnit)
		}
		currentUnit = nil
	}

	for _, rawLine := range strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n") {
		trimmed := strings.TrimSpace(rawLine)
		switch trimmed {
		case "===TALOS_PORTS===":
			flushUnit()
			section = "ports"
			continue
		case "===TALOS_SYSTEMD===":
			flushUnit()
			section = "systemd"
			continue
		case "===TALOS_DOCKER===":
			flushUnit()
			section = "docker"
			continue
		case "===TALOS_PROCS===":
			flushUnit()
			section = "procs"
			continue
		}

		switch section {
		case "ports":
			if entries := parsePortLine(trimmed); len(entries) > 0 {
				snap.Ports = append(snap.Ports, entries...)
			}
		case "systemd":
			if trimmed == "" {
				flushUnit()
				continue
			}
			eq := strings.IndexByte(rawLine, '=')
			if eq <= 0 {
				continue
			}
			k := strings.TrimSpace(rawLine[:eq])
			v := strings.TrimSpace(rawLine[eq+1:])
			if k == "Id" {
				flushUnit()
				currentUnit = &parsedSystemdUnit{ID: v}
				continue
			}
			if currentUnit == nil {
				currentUnit = &parsedSystemdUnit{}
			}
			switch k {
			case "Description":
				currentUnit.Description = v
			case "MainPID":
				if n, err := strconv.Atoi(v); err == nil && n > 0 {
					currentUnit.MainPID = int32(n)
				}
			case "ExecMainPID":
				if n, err := strconv.Atoi(v); err == nil && n > 0 {
					currentUnit.ExecMainPID = int32(n)
				}
			case "WorkingDirectory":
				currentUnit.WorkingDir = v
			case "User":
				currentUnit.User = v
			case "ExecStart":
				if currentUnit.ExecStart == "" {
					currentUnit.ExecStart = extractExecStartSummary(v)
				}
			}
		case "docker":
			if trimmed == "" {
				continue
			}
			parts := strings.SplitN(trimmed, "|", 5)
			if len(parts) < 4 {
				continue
			}
			portsRaw := ""
			if len(parts) == 5 {
				portsRaw = parts[4]
			}
			snap.Containers = append(snap.Containers, parsedDockerContainer{
				ID:        strings.TrimSpace(parts[0]),
				Name:      strings.TrimSpace(strings.TrimPrefix(parts[1], "/")),
				Image:     strings.TrimSpace(parts[2]),
				Status:    strings.TrimSpace(parts[3]),
				PortsRaw:  portsRaw,
				HostPorts: extractDockerHostPorts(portsRaw),
			})
		case "procs":
			if trimmed == "" {
				continue
			}
			parts := strings.SplitN(rawLine, "|", 9)
			if len(parts) < 9 {
				continue
			}
			pidNum, err := strconv.Atoi(strings.TrimSpace(parts[0]))
			if err != nil || pidNum <= 0 {
				continue
			}
			ppidNum, _ := strconv.Atoi(strings.TrimSpace(parts[1]))
			var hints []string
			for _, h := range strings.Split(strings.TrimSpace(parts[7]), ",") {
				if s := strings.TrimSpace(h); s != "" {
					hints = append(hints, s)
				}
			}
			snap.Procs[int32(pidNum)] = parsedProcInfo{
				PID:         int32(pidNum),
				PPID:        int32(ppidNum),
				User:        strings.TrimSpace(parts[2]),
				Comm:        strings.TrimSpace(parts[3]),
				Cwd:         strings.TrimSpace(parts[4]),
				Unit:        strings.TrimSpace(parts[5]),
				DockerID:    strings.TrimSpace(parts[6]),
				HintScripts: hints,
				Cmdline:     strings.TrimSpace(parts[8]),
			}
		}
	}
	flushUnit()
	return snap
}

func parsePortLine(line string) []parsedPortEntry {
	if line == "" || strings.HasPrefix(line, "State") || strings.HasPrefix(line, "Active") || strings.HasPrefix(line, "Proto") {
		return nil
	}
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return nil
	}
	// ss -ltnp: LISTEN 0 128 0.0.0.0:80 0.0.0.0:* users:(("nginx",pid=123,fd=6))
	// netstat -ltnp: tcp 0 0 0.0.0.0:80 0.0.0.0:* LISTEN 123/nginx
	addrField := fields[3]
	ip, port := splitHostPortLoose(addrField)
	if port <= 0 {
		return nil
	}

	var entries []parsedPortEntry
	if matches := ssPIDRe.FindAllStringSubmatch(line, -1); len(matches) > 0 {
		seenPID := make(map[int32]struct{})
		for _, m := range matches {
			pidNum, err := strconv.Atoi(m[2])
			if err != nil || pidNum <= 0 {
				continue
			}
			pid := int32(pidNum)
			if _, ok := seenPID[pid]; ok {
				continue
			}
			seenPID[pid] = struct{}{}
			entries = append(entries, parsedPortEntry{
				IP:      ip,
				Port:    port,
				PID:     pid,
				Process: m[1],
			})
		}
		return entries
	}

	// netstat style last column: 1234/java
	if len(fields) >= 7 {
		pidProg := fields[6]
		if slash := strings.IndexByte(pidProg, '/'); slash > 0 {
			if pidNum, err := strconv.Atoi(pidProg[:slash]); err == nil && pidNum > 0 {
				return []parsedPortEntry{{
					IP:      ip,
					Port:    port,
					PID:     int32(pidNum),
					Process: strings.TrimSuffix(pidProg[slash+1:], ":"),
				}}
			}
		}
	}

	return []parsedPortEntry{{IP: ip, Port: port}}
}

func splitHostPortLoose(addr string) (string, int32) {
	idx := strings.LastIndexByte(addr, ':')
	if idx < 0 || idx+1 >= len(addr) {
		return "", 0
	}
	p, err := strconv.Atoi(addr[idx+1:])
	if err != nil || p <= 0 || p > 65535 {
		return "", 0
	}
	return strings.Trim(addr[:idx], "[]"), int32(p)
}

func extractExecStartSummary(raw string) string {
	if m := execStartArgRe.FindStringSubmatch(raw); len(m) == 2 {
		return strings.TrimSpace(m[1])
	}
	if m := execStartPthRe.FindStringSubmatch(raw); len(m) == 2 {
		return strings.TrimSpace(m[1])
	}
	return strings.TrimSpace(raw)
}

func extractDockerHostPorts(raw string) []int32 {
	matches := dockerPortRe.FindAllStringSubmatch(raw, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[int32]struct{}, len(matches))
	out := make([]int32, 0, len(matches))
	for _, m := range matches {
		if p, err := strconv.Atoi(m[1]); err == nil && p > 0 && p <= 65535 {
			p32 := int32(p)
			if _, ok := seen[p32]; !ok {
				seen[p32] = struct{}{}
				out = append(out, p32)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func buildDiscoveredServices(
	snap parsedDiscoverySnapshot,
	defaultEnv string,
	boundServices []store.Service,
	allServices []store.Service,
) []DiscoveredService {
	if defaultEnv == "" {
		defaultEnv = "prod"
	}

	pidPorts := make(map[int32][]int32)
	for _, pe := range snap.Ports {
		if pe.PID > 0 && pe.Port > 0 {
			pidPorts[pe.PID] = appendUniqueInt32(pidPorts[pe.PID], pe.Port)
		}
	}

	unitByName := make(map[string]*parsedSystemdUnit, len(snap.Units))
	unitPorts := make(map[string][]int32)
	unitPIDs := make(map[string][]int32)
	unitHints := make(map[string][]string)
	unitCmds := make(map[string]string)

	for i := range snap.Units {
		u := &snap.Units[i]
		unitByName[u.ID] = u
		for _, pid := range []int32{u.MainPID, u.ExecMainPID} {
			if pid > 0 {
				unitPIDs[u.ID] = appendUniqueInt32(unitPIDs[u.ID], pid)
				for _, port := range pidPorts[pid] {
					unitPorts[u.ID] = appendUniqueInt32(unitPorts[u.ID], port)
				}
			}
		}
	}

	dockerByPrefix := make(map[string]*parsedDockerContainer, len(snap.Containers))
	dockerHostPortOwner := make(map[int32]string)
	for i := range snap.Containers {
		c := &snap.Containers[i]
		if len(c.ID) >= 12 {
			dockerByPrefix[c.ID[:12]] = c
		}
		dockerByPrefix[c.ID] = c
		for _, p := range c.HostPorts {
			dockerHostPortOwner[p] = c.Name
		}
	}

	claimedPIDs := make(map[int32]bool)
	for pid, proc := range snap.Procs {
		if proc.DockerID != "" {
			prefix := proc.DockerID
			if len(prefix) > 12 {
				prefix = prefix[:12]
			}
			if _, ok := dockerByPrefix[prefix]; ok {
				claimedPIDs[pid] = true
				continue
			}
		}
		if proc.Unit != "" && !isSessionWrapperUnit(proc.Unit) {
			if _, ok := unitByName[proc.Unit]; ok {
				claimedPIDs[pid] = true
				unitPIDs[proc.Unit] = appendUniqueInt32(unitPIDs[proc.Unit], pid)
				for _, port := range pidPorts[pid] {
					unitPorts[proc.Unit] = appendUniqueInt32(unitPorts[proc.Unit], port)
				}
				for _, h := range proc.HintScripts {
					unitHints[proc.Unit] = appendUniqueString(unitHints[proc.Unit], h)
				}
				if unitCmds[proc.Unit] == "" && proc.Cmdline != "" {
					unitCmds[proc.Unit] = proc.Cmdline
				}
				if unitByName[proc.Unit].WorkingDir == "" && proc.Cwd != "" && proc.Cwd != "/" {
					unitByName[proc.Unit].WorkingDir = proc.Cwd
				}
				if unitByName[proc.Unit].User == "" && proc.User != "" {
					unitByName[proc.Unit].User = proc.User
				}
			}
		}
	}

	out := make([]DiscoveredService, 0, len(snap.Units)+len(snap.Containers)+len(snap.Procs))

	// 1. Systemd running services
	for _, u := range snap.Units {
		shortName := sanitizeServiceName(strings.TrimSuffix(u.ID, ".service"))
		if shortName == "" {
			continue
		}
		ports := sortedInt32s(unitPorts[u.ID])
		pids := sortedInt32s(unitPIDs[u.ID])
		cat := classifyService(shortName, u.ID, unitCmds[u.ID]+" "+u.ExecStart, false)
		primaryPort := int32(0)
		if len(ports) > 0 {
			primaryPort = ports[0]
		}
		detail := u.ExecStart
		if detail == "" {
			detail = unitCmds[u.ID]
		}
		summary := u.Description
		if summary == "" {
			summary = "Systemd 服务 " + u.ID
		}
		suggested := store.Service{
			Name:             shortName,
			Env:              defaultEnv,
			Owner:            normalizeSuggestedOwner(u.User),
			Cwd:              cleanWorkingDir(u.WorkingDir),
			CheckType:        "systemd",
			SystemdUnit:      u.ID,
			CheckPort:        primaryPort > 0,
			Port:             primaryPort,
			HealCmd:          "systemctl restart " + u.ID,
			ProcNum:          1,
			RestartLimit:     3,
			CheckIntervalSec: 10,
			CooldownSec:      5,
			HTTPTimeoutSec:   5,
			Enabled:          store.BoolPtr(true),
		}
		item := DiscoveredService{
			Key:              "systemd:" + u.ID,
			Name:             shortName,
			Category:         cat,
			Source:           "systemd",
			Summary:          summary,
			Detail:           detail,
			Ports:            ports,
			PIDs:             pids,
			User:             u.User,
			Cwd:              cleanWorkingDir(u.WorkingDir),
			HintScripts:      unitHints[u.ID],
			SuggestedService: suggested,
		}
		annotateServiceMatches(&item, boundServices, allServices)
		out = append(out, item)
	}

	// 2. Docker containers
	for _, c := range snap.Containers {
		if c.Name == "" {
			continue
		}
		isK8sPause := strings.HasPrefix(c.Name, "k8s_POD_") || strings.Contains(strings.ToLower(c.Image), "/pause")
		cat := classifyService(c.Name, c.Image, c.Image, isK8sPause)
		primaryPort := int32(0)
		if len(c.HostPorts) > 0 {
			primaryPort = c.HostPorts[0]
		}
		svcName := sanitizeServiceName(c.Name)
		suggested := store.Service{
			Name:             svcName,
			Env:              defaultEnv,
			CheckType:        "docker",
			DockerContainer:  c.Name,
			CheckPort:        primaryPort > 0,
			Port:             primaryPort,
			HealCmd:          "docker restart " + c.Name,
			ProcNum:          1,
			RestartLimit:     3,
			CheckIntervalSec: 10,
			CooldownSec:      5,
			HTTPTimeoutSec:   5,
			Enabled:          store.BoolPtr(true),
		}
		item := DiscoveredService{
			Key:              "docker:" + c.Name,
			Name:             svcName,
			Category:         cat,
			Source:           "docker",
			Summary:          fmt.Sprintf("镜像 %s (%s)", c.Image, c.Status),
			Detail:           strings.TrimSpace(c.PortsRaw),
			Ports:            c.HostPorts,
			PIDs:             []int32{},
			SuggestedService: suggested,
		}
		annotateServiceMatches(&item, boundServices, allServices)
		out = append(out, item)
	}

	// 3. Standalone listening processes (not claimed by systemd or docker)
	type procGroup struct {
		name        string
		pattern     string
		cwd         string
		user        string
		cmdline     string
		comm        string
		pids        []int32
		ports       []int32
		hintScripts []string
	}
	groups := make(map[string]*procGroup)
	groupOrder := make([]string, 0)

	// Sort PIDs deterministically
	procPIDs := make([]int32, 0, len(snap.Procs))
	for pid := range snap.Procs {
		procPIDs = append(procPIDs, pid)
	}
	sort.Slice(procPIDs, func(i, j int) bool { return procPIDs[i] < procPIDs[j] })

	for _, pid := range procPIDs {
		if claimedPIDs[pid] {
			continue
		}
		proc := snap.Procs[pid]
		ports := sortedInt32s(pidPorts[pid])
		if len(ports) == 0 {
			continue
		}
		// Skip docker-proxy when its host port already belongs to a discovered container.
		if proc.Comm == "docker-proxy" {
			allOwnedByDocker := true
			for _, p := range ports {
				if _, ok := dockerHostPortOwner[p]; !ok {
					allOwnedByDocker = false
					break
				}
			}
			if allOwnedByDocker {
				continue
			}
		}

		name, pattern := inferProcessIdentity(proc.Comm, proc.Cmdline, proc.Cwd)
		if name == "" || pattern == "" {
			continue
		}
		gKey := strings.ToLower(pattern) + "|" + cleanWorkingDir(proc.Cwd)
		grp, ok := groups[gKey]
		if !ok {
			grp = &procGroup{
				name:    name,
				pattern: pattern,
				cwd:     cleanWorkingDir(proc.Cwd),
				user:    proc.User,
				cmdline: proc.Cmdline,
				comm:    proc.Comm,
			}
			groups[gKey] = grp
			groupOrder = append(groupOrder, gKey)
		}
		grp.pids = appendUniqueInt32(grp.pids, pid)
		for _, p := range ports {
			grp.ports = appendUniqueInt32(grp.ports, p)
		}
		for _, h := range proc.HintScripts {
			grp.hintScripts = appendUniqueString(grp.hintScripts, h)
		}
	}

	// Fallback: listening ports reported without /proc detail (e.g. non-root or fallback mode)
	seenPorts := make(map[int32]bool)
	for _, it := range out {
		for _, p := range it.Ports {
			seenPorts[p] = true
		}
	}
	for _, gKey := range groupOrder {
		grp := groups[gKey]
		ports := sortedInt32s(grp.ports)
		for _, p := range ports {
			seenPorts[p] = true
		}
		cat := classifyService(grp.name, grp.comm, grp.cmdline, false)
		primaryPort := int32(0)
		if len(ports) > 0 {
			primaryPort = ports[0]
		}
		suggested := store.Service{
			Name:             grp.name,
			Env:              defaultEnv,
			Owner:            normalizeSuggestedOwner(grp.user),
			Cwd:              grp.cwd,
			CheckType:        "process",
			CmdlinePattern:   grp.pattern,
			ProcNum:          1,
			CheckPort:        primaryPort > 0,
			Port:             primaryPort,
			HealCmd:          "",
			RestartLimit:     3,
			CheckIntervalSec: 10,
			CooldownSec:      5,
			HTTPTimeoutSec:   5,
			Enabled:          store.BoolPtr(true),
		}
		item := DiscoveredService{
			Key:              "process:" + gKey,
			Name:             grp.name,
			Category:         cat,
			Source:           "process",
			Summary:          fmt.Sprintf("独立进程 %s（匹配: %s）", grp.comm, grp.pattern),
			Detail:           grp.cmdline,
			Ports:            ports,
			PIDs:             sortedInt32s(grp.pids),
			User:             grp.user,
			Cwd:              grp.cwd,
			HintScripts:      grp.hintScripts,
			SuggestedService: suggested,
		}
		annotateServiceMatches(&item, boundServices, allServices)
		out = append(out, item)
	}

	// Any uncovered listening ports from fallback / stored ports
	portBuckets := make(map[string][]parsedPortEntry)
	portBucketOrder := make([]string, 0)
	for _, pe := range snap.Ports {
		if pe.Port <= 0 || seenPorts[pe.Port] {
			continue
		}
		if pe.Process == "docker-proxy" {
			if _, ok := dockerHostPortOwner[pe.Port]; ok {
				continue
			}
		}
		if pe.PID > 0 && claimedPIDs[pe.PID] {
			continue
		}
		procName := strings.TrimSpace(pe.Process)
		key := fmt.Sprintf("%s:%d", procName, pe.Port)
		if _, ok := portBuckets[key]; !ok {
			portBucketOrder = append(portBucketOrder, key)
		}
		portBuckets[key] = append(portBuckets[key], pe)
	}
	for _, key := range portBucketOrder {
		entries := portBuckets[key]
		first := entries[0]
		baseName := sanitizeServiceName(first.Process)
		if baseName == "" {
			baseName = fmt.Sprintf("tcp-%d", first.Port)
		}
		cat := classifyService(baseName, first.Process, first.Process, first.Port == 22 && first.Process == "")
		pids := make([]int32, 0, len(entries))
		for _, e := range entries {
			if e.PID > 0 {
				pids = appendUniqueInt32(pids, e.PID)
			}
		}
		suggested := store.Service{
			Name:             baseName,
			Env:              defaultEnv,
			CheckType:        "port",
			CheckPort:        true,
			Port:             first.Port,
			ProcNum:          1,
			RestartLimit:     3,
			CheckIntervalSec: 10,
			CooldownSec:      5,
			HTTPTimeoutSec:   5,
			Enabled:          store.BoolPtr(true),
		}
		if first.Process != "" {
			suggested.CheckType = "process"
			suggested.CmdlinePattern = first.Process
		}
		item := DiscoveredService{
			Key:              "port:" + key,
			Name:             baseName,
			Category:         cat,
			Source:           "port",
			Summary:          fmt.Sprintf("监听 TCP 端口 %d (%s)", first.Port, first.Process),
			Detail:           fmt.Sprintf("tcp %s:%d", first.IP, first.Port),
			Ports:            []int32{first.Port},
			PIDs:             sortedInt32s(pids),
			SuggestedService: suggested,
		}
		annotateServiceMatches(&item, boundServices, allServices)
		out = append(out, item)
	}

	sort.SliceStable(out, func(i, j int) bool {
		ri := discoveredSortRank(out[i])
		rj := discoveredSortRank(out[j])
		if ri != rj {
			return ri < rj
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func discoveredSortRank(d DiscoveredService) int {
	catRank := map[string]int{"business": 0, "middleware": 1, "system": 2}[d.Category]
	if d.AlreadyMonitored {
		return 10 + catRank
	}
	return catRank
}

func annotateServiceMatches(item *DiscoveredService, boundServices, allServices []store.Service) {
	if matched, ok := findMatchingService(item, boundServices); ok {
		item.AlreadyMonitored = true
		item.MatchedServiceID = matched.ID
		item.MatchedServiceName = matched.Name
		item.MatchedServiceEnabled = store.BoolPtr(matched.IsEnabled())
		item.SuggestedAction = "monitored"
		return
	}
	if existing, ok := findMatchingService(item, allServices); ok {
		item.ExistingServiceID = existing.ID
		item.ExistingServiceName = existing.Name
		item.SuggestedAction = "bind_existing"
		return
	}
	item.SuggestedAction = "create"
}

func findMatchingService(item *DiscoveredService, pool []store.Service) (store.Service, bool) {
	sug := item.SuggestedService
	candUnit := normalizeUnitName(sug.SystemdUnit)
	candContainer := strings.ToLower(strings.TrimSpace(sug.DockerContainer))
	candName := strings.ToLower(strings.TrimSpace(item.Name))
	candCmd := strings.ToLower(strings.TrimSpace(item.Detail + " " + sug.CmdlinePattern))

	for _, svc := range pool {
		ct := strings.ToLower(strings.TrimSpace(svc.CheckType))
		if ct == "systemd" && candUnit != "" && normalizeUnitName(svc.SystemdUnit) == candUnit {
			return svc, true
		}
		if ct == "docker" && candContainer != "" && strings.ToLower(strings.TrimSpace(svc.DockerContainer)) == candContainer {
			return svc, true
		}
		if ct == "process" && strings.TrimSpace(svc.CmdlinePattern) != "" && candCmd != "" {
			pat := strings.ToLower(strings.TrimSpace(svc.CmdlinePattern))
			if strings.Contains(candCmd, pat) {
				if svc.Port == 0 || hasInt32(item.Ports, svc.Port) {
					return svc, true
				}
			}
		}
		if (ct == "port" || svc.CheckPort) && svc.Port > 0 && hasInt32(item.Ports, svc.Port) {
			if strings.EqualFold(strings.TrimSpace(svc.Name), candName) || ct == "port" {
				return svc, true
			}
		}
	}
	// Fallback match by exact normalized name (prevents unique index collision on (name, env))
	for _, svc := range pool {
		if strings.EqualFold(strings.TrimSpace(svc.Name), candName) &&
			strings.EqualFold(strings.TrimSpace(svc.Env), strings.TrimSpace(sug.Env)) {
			return svc, true
		}
	}
	return store.Service{}, false
}

func normalizeUnitName(u string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u), ".service"))
}

func inferProcessIdentity(comm, cmdline, cwd string) (name, pattern string) {
	comm = strings.TrimSpace(comm)
	cmdline = strings.TrimSpace(cmdline)
	cwd = cleanWorkingDir(cwd)
	tokens := strings.Fields(cmdline)
	lowerComm := strings.ToLower(comm)

	// Java applications: extract .jar or app name / tomcat path
	if lowerComm == "java" || (len(tokens) > 0 && strings.HasSuffix(strings.ToLower(tokens[0]), "/java")) {
		if m := jarNameRe.FindStringSubmatch(cmdline); len(m) == 2 {
			jarBase := m[1]
			clean := strings.TrimSuffix(jarBase, ".jar")
			clean = versionTailRe.ReplaceAllString(clean, "")
			clean = sanitizeServiceName(clean)
			if clean == "" {
				clean = sanitizeServiceName(strings.TrimSuffix(jarBase, ".jar"))
			}
			return clean, jarBase
		}
		for _, tok := range tokens {
			for _, prefix := range []string{"-Dspring.application.name=", "-Dapp.name=", "-Dproject.name=", "-Dcatalina.base="} {
				if strings.HasPrefix(tok, prefix) {
					val := strings.TrimPrefix(tok, prefix)
					if prefix == "-Dcatalina.base=" {
						base := sanitizeServiceName(filepath.Base(val))
						if base != "" {
							return base, tok
						}
					} else if base := sanitizeServiceName(val); base != "" {
						return base, tok
					}
				}
			}
		}
		if cwd != "" {
			base := sanitizeServiceName(filepath.Base(cwd))
			if base != "" {
				return base, base
			}
		}
		return "java-app", "java"
	}

	// Python / Node / Ruby / PHP / Shell interpreters: extract target script or module
	switch lowerComm {
	case "python", "python2", "python3", "node", "nodejs", "ruby", "php", "perl":
		for i := 1; i < len(tokens); i++ {
			tok := tokens[i]
			if strings.HasPrefix(tok, "-") {
				if tok == "-m" && i+1 < len(tokens) {
					mod := sanitizeServiceName(tokens[i+1])
					if mod != "" {
						return mod, tokens[i+1]
					}
				}
				continue
			}
			base := filepath.Base(tok)
			ext := filepath.Ext(base)
			clean := sanitizeServiceName(strings.TrimSuffix(base, ext))
			if clean == "" || clean == "index" || clean == "main" || clean == "app" || clean == "server" {
				if cwd != "" {
					if dirName := sanitizeServiceName(filepath.Base(cwd)); dirName != "" {
						clean = dirName
					}
				}
			}
			if clean == "" {
				clean = lowerComm + "-app"
			}
			return clean, tok
		}
	}

	// Native binary
	if len(tokens) > 0 {
		bin := tokens[0]
		base := sanitizeServiceName(filepath.Base(strings.TrimSuffix(bin, ":")))
		if base == "" {
			base = sanitizeServiceName(comm)
		}
		pat := bin
		if len(pat) > 120 {
			pat = base
		}
		if pat == "" {
			pat = base
		}
		return base, pat
	}

	clean := sanitizeServiceName(comm)
	return clean, clean
}

var (
	systemServiceExact = map[string]bool{
		"sshd": true, "ssh": true, "dbus": true, "dbus-daemon": true, "dbus-broker": true,
		"crond": true, "cron": true, "atd": true, "rsyslog": true, "rsyslogd": true,
		"syslog-ng": true, "auditd": true, "chronyd": true, "ntpd": true, "polkit": true,
		"networkmanager": true, "irqbalance": true, "tuned": true, "udisks2": true,
		"snapd": true, "packagekit": true, "unattended-upgrades": true, "acpid": true,
		"rpcbind": true, "gssproxy": true, "lvmetad": true, "multipathd": true,
		"firewalld": true, "ufw": true, "postfix": true, "master": true, "dhclient": true,
		"avahi-daemon": true, "modemmanager": true, "wpa_supplicant": true, "cups": true,
		"cupsd": true, "cups-browsed": true, "dnsmasq": true, "rpc.statd": true,
		"rpc.mountd": true, "talos-agent": true, "categraf": true, "node_exporter": true,
		"promtail": true, "fluent-bit": true, "docker": true, "dockerd": true,
		"containerd": true, "kubelet": true, "kube-proxy": true, "flanneld": true,
		"docker-proxy": true, "qemu-ga": true, "cloud-init": true, "waagent": true,
		"aliyun-service": true, "assist_daemon": true, "agent": true, "vmtoolsd": true,
		"rhsmcertd": true, "abrtd": true, "abrt-oops": true, "smartd": true,
		"sysstat": true, "rngd": true, "haveged": true, "acct": true, "kdump": true,
		"accounts-daemon": true, "bluetooth": true, "power-profiles-daemon": true,
		"rtkit-daemon": true, "upower": true, "colord": true, "sddm": true,
		"gdm": true, "lightdm": true, "thermald": true, "intel_lpmd": true,
		"fwupd": true, "boltd": true, "geoclue": true, "iwd": true, "pcscd": true,
	}
	systemServicePrefixes = []string{
		"systemd-", "getty@", "serial-getty@", "user@", "k8s_pod_", "rpc.", "abrt-", "lvm2-", "iscsi", "dirmngr@", "gpg-agent@",
	}
	middlewareKeywords = []string{
		"nginx", "openresty", "haproxy", "caddy", "envoy", "traefik", "httpd", "apache",
		"mysql", "mariadb", "postgres", "redis", "memcached", "mongo", "elastic", "kibana",
		"logstash", "kafka", "zookeeper", "rabbitmq", "beam.smp", "nats", "etcd", "consul",
		"minio", "clickhouse", "influx", "prometheus", "victoria", "grafana", "nacos",
		"rocketmq", "emqx", "squid", "sing-box", "jenkins", "gitlab", "sonar", "nexus", "harbor",
	}
)

func isSessionWrapperUnit(unit string) bool {
	lu := strings.ToLower(strings.TrimSpace(unit))
	return strings.HasPrefix(lu, "user@") ||
		lu == "sshd.service" ||
		lu == "ssh.service" ||
		strings.HasPrefix(lu, "sshd@") ||
		strings.HasPrefix(lu, "session-")
}

func classifyService(name, secondary, cmdline string, forceSystem bool) string {
	if forceSystem {
		return "system"
	}
	ln := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(name), ".service"))
	ls := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(secondary), ".service"))
	if systemServiceExact[ln] || systemServiceExact[ls] {
		return "system"
	}
	for _, p := range systemServicePrefixes {
		if strings.HasPrefix(ln, p) || strings.HasPrefix(ls, p) {
			return "system"
		}
	}
	combined := ln + " " + ls + " " + strings.ToLower(cmdline)
	for _, kw := range middlewareKeywords {
		if strings.Contains(combined, kw) {
			return "middleware"
		}
	}
	return "business"
}

func sanitizeServiceName(raw string) string {
	s := strings.TrimSpace(raw)
	s = sanitizeNameRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-._")
	if len(s) > 64 {
		s = s[:64]
	}
	return s
}

func cleanWorkingDir(cwd string) string {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" || cwd == "/" || strings.HasSuffix(cwd, " (deleted)") {
		return ""
	}
	return cwd
}

func normalizeSuggestedOwner(user string) string {
	u := strings.TrimSpace(user)
	if u == "" || u == "root" || u == "0" {
		return ""
	}
	return u
}

func appendUniqueInt32(slice []int32, val int32) []int32 {
	if val <= 0 || hasInt32(slice, val) {
		return slice
	}
	return append(slice, val)
}

func hasInt32(slice []int32, val int32) bool {
	for _, v := range slice {
		if v == val {
			return true
		}
	}
	return false
}

func sortedInt32s(in []int32) []int32 {
	if len(in) == 0 {
		return []int32{}
	}
	out := make([]int32, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func appendUniqueString(slice []string, val string) []string {
	for _, v := range slice {
		if v == val {
			return slice
		}
	}
	return append(slice, val)
}
