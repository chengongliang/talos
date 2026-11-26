package agent

import (
	talospb "Talos/internal/proto"
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/host"
	"github.com/shirou/gopsutil/v3/load"
	"github.com/shirou/gopsutil/v3/mem"
	psnet "github.com/shirou/gopsutil/v3/net"
	"github.com/shirou/gopsutil/v3/process"
)

const AgentVersion = "2.0.0"

var ignoredFSTypes = map[string]bool{
	"tmpfs": true, "devtmpfs": true, "squashfs": true, "overlay": true,
	"proc": true, "sysfs": true, "cgroup": true, "cgroup2": true,
	"devpts": true, "securityfs": true, "pstore": true, "efivarfs": true,
	"autofs": true, "mqueue": true, "hugetlbfs": true, "debugfs": true,
	"tracefs": true, "fusectl": true, "configfs": true, "nsfs": true,
	"binfmt_misc": true, "rpc_pipefs": true, "bpf": true, "ramfs": true,
}

// Collector gathers static host inventory and periodic system load/health metrics without CGO.
type Collector struct {
	nodeID   string
	hostName string
	labels   map[string]string

	mu          sync.Mutex
	prevNetRx   uint64
	prevNetTx   uint64
	prevNetTime time.Time
	prevOOMKill uint64
	oomInited   bool
}

// NewCollector initializes a host metrics collector and warms up CPU delta state.
func NewCollector(nodeID, hostName string, labels map[string]string) *Collector {
	_, _ = cpu.Percent(0, false)
	rx, tx := readTotalNetBytes(context.Background())
	oom, oomOK := readOOMKillCount()
	return &Collector{
		nodeID:      nodeID,
		hostName:    hostName,
		labels:      labels,
		prevNetRx:   rx,
		prevNetTx:   tx,
		prevNetTime: time.Now(),
		prevOOMKill: oom,
		oomInited:   oomOK,
	}
}

// CollectNodeInfo gathers host hardware, OS, IP addresses, disks, and listening ports.
func (c *Collector) CollectNodeInfo(ctx context.Context) (*talospb.NodeRegister, error) {
	info, _ := host.InfoWithContext(ctx)
	hn := c.hostName
	if hn == "" && info != nil {
		hn = info.Hostname
	}
	if hn == "" {
		hn, _ = os.Hostname()
	}

	primaryIP, allIPs := discoverIPs()

	cpuModel := ""
	if cpuInfos, err := cpu.InfoWithContext(ctx); err == nil && len(cpuInfos) > 0 {
		cpuModel = strings.TrimSpace(cpuInfos[0].ModelName)
	}
	cores, _ := cpu.CountsWithContext(ctx, true)
	if cores <= 0 {
		cores = runtime.NumCPU()
	}

	var memTotal uint64
	if vm, err := mem.VirtualMemoryWithContext(ctx); err == nil && vm != nil {
		memTotal = vm.Total
	}

	disks := collectDiskSummaries(ctx)
	ports := collectListeningPorts(ctx)

	reg := &talospb.NodeRegister{
		NodeId:         c.nodeID,
		Hostname:       hn,
		PrimaryIp:      primaryIP,
		AllIps:         allIPs,
		Os:             runtime.GOOS,
		Arch:           runtime.GOARCH,
		CpuModel:       cpuModel,
		CpuCores:       int32(cores),
		MemTotalBytes:  memTotal,
		Disks:          disks,
		ListeningPorts: ports,
		AgentVersion:   AgentVersion,
		Labels:         c.labels,
	}
	if info != nil {
		if info.Platform != "" {
			reg.Platform = strings.TrimSpace(info.Platform + " " + info.PlatformVersion)
		} else {
			reg.Platform = info.OS
		}
		reg.KernelVersion = info.KernelVersion
	}
	return reg, nil
}

// CollectMetrics gathers point-in-time CPU, memory, load, disk/inode, network, FD, TCP, zombie, and OOM metrics.
func (c *Collector) CollectMetrics(ctx context.Context, includePorts bool) (*talospb.NodeMetricsReport, error) {
	rep := &talospb.NodeMetricsReport{}

	if pcts, err := cpu.PercentWithContext(ctx, 0, false); err == nil && len(pcts) > 0 {
		rep.CpuPercent = round2(pcts[0])
	}
	if avg, err := load.AvgWithContext(ctx); err == nil && avg != nil {
		rep.Load1 = round2(avg.Load1)
		rep.Load5 = round2(avg.Load5)
		rep.Load15 = round2(avg.Load15)
	}
	if vm, err := mem.VirtualMemoryWithContext(ctx); err == nil && vm != nil {
		rep.MemTotalBytes = vm.Total
		rep.MemUsedBytes = vm.Used
		rep.MemAvailableBytes = vm.Available
		rep.MemPercent = round2(vm.UsedPercent)
	}
	if sw, err := mem.SwapMemoryWithContext(ctx); err == nil && sw != nil {
		rep.SwapPercent = round2(sw.UsedPercent)
	}

	rep.Disks = collectDiskMetrics(ctx)

	now := time.Now()
	rx, tx := readTotalNetBytes(ctx)
	c.mu.Lock()
	elapsed := now.Sub(c.prevNetTime).Seconds()
	if elapsed > 0 {
		if rx >= c.prevNetRx {
			rep.NetRxBytesPerSec = round2(float64(rx-c.prevNetRx) / elapsed)
		}
		if tx >= c.prevNetTx {
			rep.NetTxBytesPerSec = round2(float64(tx-c.prevNetTx) / elapsed)
		}
	}
	c.prevNetRx = rx
	c.prevNetTx = tx
	c.prevNetTime = now

	if curOOM, ok := readOOMKillCount(); ok {
		if c.oomInited && curOOM >= c.prevOOMKill {
			rep.OomKillCount = curOOM - c.prevOOMKill
		}
		c.prevOOMKill = curOOM
		c.oomInited = true
	}
	c.mu.Unlock()

	rep.FdAllocated, rep.FdMax = readFileNR()
	rep.TcpEstablished, rep.TcpTimeWait, rep.TcpCloseWait = collectTCPStates(ctx)
	rep.ZombieCount = countZombies()
	if up, err := host.UptimeWithContext(ctx); err == nil {
		rep.UptimeSec = up
	}
	if includePorts {
		rep.ListeningPorts = collectListeningPorts(ctx)
	}
	return rep, nil
}

func discoverIPs() (string, []string) {
	var ips []string
	seen := make(map[string]struct{})
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, addr := range addrs {
				var ip net.IP
				switch v := addr.(type) {
				case *net.IPNet:
					ip = v.IP
				case *net.IPAddr:
					ip = v.IP
				}
				if ip == nil || ip.IsLoopback() {
					continue
				}
				v4 := ip.To4()
				if v4 == nil {
					continue
				}
				s := v4.String()
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					ips = append(ips, s)
				}
			}
		}
	}

	primary := detectOutboundIP()
	if primary == "" && len(ips) > 0 {
		primary = ips[0]
	}
	if primary == "" {
		primary = "127.0.0.1"
	}
	if _, ok := seen[primary]; !ok && primary != "127.0.0.1" {
		ips = append([]string{primary}, ips...)
	}
	return primary, ips
}

func detectOutboundIP() string {
	conn, err := net.DialTimeout("udp4", "8.8.8.8:80", 200*time.Millisecond)
	if err != nil {
		return ""
	}
	defer conn.Close()
	if addr, ok := conn.LocalAddr().(*net.UDPAddr); ok && addr.IP != nil && !addr.IP.IsLoopback() {
		return addr.IP.String()
	}
	return ""
}

func collectDiskSummaries(ctx context.Context) []*talospb.DiskSummary {
	parts, err := disk.PartitionsWithContext(ctx, false)
	if err != nil {
		return nil
	}
	seenMount := make(map[string]struct{})
	var out []*talospb.DiskSummary
	for _, p := range parts {
		if _, skip := ignoredFSTypes[strings.ToLower(p.Fstype)]; skip {
			continue
		}
		if _, ok := seenMount[p.Mountpoint]; ok {
			continue
		}
		usage, err := disk.UsageWithContext(ctx, p.Mountpoint)
		if err != nil || usage == nil || usage.Total == 0 {
			continue
		}
		seenMount[p.Mountpoint] = struct{}{}
		out = append(out, &talospb.DiskSummary{
			Device:     p.Device,
			Mountpoint: p.Mountpoint,
			Fstype:     p.Fstype,
			TotalBytes: usage.Total,
		})
	}
	return out
}

func collectDiskMetrics(ctx context.Context) []*talospb.DiskMetric {
	parts, err := disk.PartitionsWithContext(ctx, false)
	if err != nil {
		return nil
	}
	seenMount := make(map[string]struct{})
	var out []*talospb.DiskMetric
	for _, p := range parts {
		if _, skip := ignoredFSTypes[strings.ToLower(p.Fstype)]; skip {
			continue
		}
		if _, ok := seenMount[p.Mountpoint]; ok {
			continue
		}
		usage, err := disk.UsageWithContext(ctx, p.Mountpoint)
		if err != nil || usage == nil || usage.Total == 0 {
			continue
		}
		seenMount[p.Mountpoint] = struct{}{}
		out = append(out, &talospb.DiskMetric{
			Mountpoint:    p.Mountpoint,
			Fstype:        p.Fstype,
			TotalBytes:    usage.Total,
			UsedBytes:     usage.Used,
			UsedPercent:   round2(usage.UsedPercent),
			InodesPercent: round2(usage.InodesUsedPercent),
		})
	}
	return out
}

func readTotalNetBytes(ctx context.Context) (rx, tx uint64) {
	counters, err := psnet.IOCountersWithContext(ctx, true)
	if err != nil {
		return 0, 0
	}
	for _, c := range counters {
		if c.Name == "lo" || strings.HasPrefix(c.Name, "lo") {
			continue
		}
		rx += c.BytesRecv
		tx += c.BytesSent
	}
	return rx, tx
}

func readFileNR() (allocated, max uint64) {
	if runtime.GOOS != "linux" {
		return 0, 0
	}
	data, err := os.ReadFile("/proc/sys/fs/file-nr")
	if err != nil {
		return 0, 0
	}
	fields := strings.Fields(string(data))
	if len(fields) >= 3 {
		allocated, _ = strconv.ParseUint(fields[0], 10, 64)
		max, _ = strconv.ParseUint(fields[2], 10, 64)
	}
	return allocated, max
}

func readOOMKillCount() (uint64, bool) {
	if runtime.GOOS != "linux" {
		return 0, false
	}
	f, err := os.Open("/proc/vmstat")
	if err != nil {
		return 0, false
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "oom_kill ") {
			fields := strings.Fields(line)
			if len(fields) == 2 {
				val, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return val, true
				}
			}
		}
	}
	return 0, false
}

func collectTCPStates(ctx context.Context) (established, timeWait, closeWait int32) {
	conns, err := psnet.ConnectionsWithContext(ctx, "tcp")
	if err != nil {
		return 0, 0, 0
	}
	for _, conn := range conns {
		switch conn.Status {
		case "ESTABLISHED":
			established++
		case "TIME_WAIT":
			timeWait++
		case "CLOSE_WAIT":
			closeWait++
		}
	}
	return established, timeWait, closeWait
}

func collectListeningPorts(ctx context.Context) []*talospb.PortBinding {
	conns, err := psnet.ConnectionsWithContext(ctx, "inet")
	if err != nil {
		return nil
	}
	procNames := make(map[int32]string)
	seen := make(map[string]struct{})
	var out []*talospb.PortBinding

	for _, conn := range conns {
		proto := "tcp"
		if conn.Type == 2 { // SOCK_DGRAM
			proto = "udp"
		}
		if proto == "tcp" && conn.Status != "LISTEN" {
			continue
		}
		if conn.Laddr.Port == 0 {
			continue
		}
		key := fmt.Sprintf("%s|%s|%d", proto, conn.Laddr.IP, conn.Laddr.Port)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}

		name := ""
		if conn.Pid > 0 {
			if cached, ok := procNames[conn.Pid]; ok {
				name = cached
			} else {
				if p, err := process.NewProcessWithContext(ctx, conn.Pid); err == nil {
					if n, err := p.NameWithContext(ctx); err == nil {
						name = n
					}
				}
				procNames[conn.Pid] = name
			}
		}
		out = append(out, &talospb.PortBinding{
			Proto:   proto,
			Ip:      conn.Laddr.IP,
			Port:    conn.Laddr.Port,
			Pid:     conn.Pid,
			Process: name,
		})
		if len(out) >= 200 {
			break
		}
	}
	return out
}

func countZombies() int32 {
	if runtime.GOOS != "linux" {
		return 0
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	var zombies int32
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "stat"))
		if err != nil {
			continue
		}
		s := string(b)
		idx := strings.LastIndexByte(s, ')')
		if idx < 0 || idx+2 >= len(s) {
			continue
		}
		if s[idx+2] == 'Z' {
			zombies++
		}
	}
	return zombies
}

func round2(v float64) float64 {
	if v < 0 {
		return 0
	}
	return float64(int64(v*100+0.5)) / 100
}
