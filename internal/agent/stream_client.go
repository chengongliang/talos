package agent

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	"Talos/internal/pkg/logtail"
	talospb "Talos/internal/proto"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// StreamClient manages the persistent bidirectional gRPC stream from Agent to Server.
type StreamClient struct {
	cfg        *conf.AgentConf
	collector  *Collector
	exec       *executor.StreamExecutor
	supervisor *Supervisor

	sendMu     sync.Mutex
	stream     talospb.AgentChannel_ConnectClient
	connected  bool
	connMu     sync.RWMutex
	bufferMu   sync.Mutex
	healBuffer []*talospb.HealEventReport

	tasksMu      sync.Mutex
	runningTasks map[string]context.CancelFunc

	intervalMu        sync.RWMutex
	collectInterval   time.Duration
	intervalChangedCh chan struct{}
}

// NewStreamClient constructs an Agent gRPC stream client.
func NewStreamClient(cfg *conf.AgentConf, collector *Collector, exec *executor.StreamExecutor) *StreamClient {
	interval := cfg.CollectIntervalSec
	if interval <= 0 {
		interval = 10
	}
	return &StreamClient{
		cfg:               cfg,
		collector:         collector,
		exec:              exec,
		runningTasks:      make(map[string]context.CancelFunc),
		collectInterval:   time.Duration(interval) * time.Second,
		intervalChangedCh: make(chan struct{}, 1),
	}
}

// AttachSupervisor binds the supervisor used for service synchronization and control commands.
func (c *StreamClient) AttachSupervisor(sup *Supervisor) {
	c.supervisor = sup
}

// Connected reports whether the stream to Server is currently active.
func (c *StreamClient) Connected() bool {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	return c.connected
}

// SendTaskEvent streams a live command output chunk or completion event to Server.
func (c *StreamClient) SendTaskEvent(ev *talospb.TaskStreamEvent) {
	if ev == nil {
		return
	}
	_ = c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_TaskEvent{TaskEvent: ev},
	})
}

// SendHealEvent sends a service self-healing event, buffering it locally if disconnected.
func (c *StreamClient) SendHealEvent(ev *talospb.HealEventReport) {
	if ev == nil {
		return
	}
	err := c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_HealEvent{HealEvent: ev},
	})
	if err != nil {
		c.enqueueHealEvent(ev)
	}
}

func (c *StreamClient) enqueueHealEvent(ev *talospb.HealEventReport) {
	limit := c.cfg.EventBufferSize
	if limit <= 0 {
		limit = 256
	}
	c.bufferMu.Lock()
	defer c.bufferMu.Unlock()
	if len(c.healBuffer) >= limit {
		c.healBuffer = append(c.healBuffer[1:], ev)
	} else {
		c.healBuffer = append(c.healBuffer, ev)
	}
}

func (c *StreamClient) flushHealBuffer() {
	c.bufferMu.Lock()
	pending := c.healBuffer
	c.healBuffer = nil
	c.bufferMu.Unlock()

	for i, ev := range pending {
		err := c.sendMessage(&talospb.AgentMessage{
			NodeId:      c.cfg.NodeID,
			TimestampMs: time.Now().UnixMilli(),
			Payload:     &talospb.AgentMessage_HealEvent{HealEvent: ev},
		})
		if err != nil {
			// Put remaining events back.
			c.bufferMu.Lock()
			c.healBuffer = append(pending[i:], c.healBuffer...)
			if len(c.healBuffer) > c.cfg.EventBufferSize && c.cfg.EventBufferSize > 0 {
				c.healBuffer = c.healBuffer[len(c.healBuffer)-c.cfg.EventBufferSize:]
			}
			c.bufferMu.Unlock()
			return
		}
	}
}

func (c *StreamClient) sendMessage(msg *talospb.AgentMessage) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.stream == nil {
		return fmt.Errorf("agent stream not connected")
	}
	return c.stream.Send(msg)
}

func (c *StreamClient) setStream(s talospb.AgentChannel_ConnectClient) {
	c.sendMu.Lock()
	c.stream = s
	c.sendMu.Unlock()

	c.connMu.Lock()
	c.connected = s != nil
	c.connMu.Unlock()
}

// Run maintains the long-lived connection loop with jittered exponential backoff until ctx is cancelled.
func (c *StreamClient) Run(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := c.connectAndServe(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Printf("[stream] disconnected from %s: %v", c.cfg.ServerAddr, err)
		}

		jitter := time.Duration(rand.Int63n(int64(backoff/5) + 1))
		wait := backoff + jitter
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func (c *StreamClient) connectAndServe(ctx context.Context) error {
	dialCtx, cancelDial := context.WithTimeout(ctx, 5*time.Second)
	defer cancelDial()

	conn, err := grpc.DialContext(
		dialCtx,
		c.cfg.ServerAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("dial server: %w", err)
	}
	defer conn.Close()

	streamCtx := ctx
	if c.cfg.AuthToken != "" {
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, "authorization", "Bearer "+c.cfg.AuthToken)
	}
	streamCtx, cancelStream := context.WithCancel(streamCtx)
	defer cancelStream()

	client := talospb.NewAgentChannelClient(conn)
	stream, err := client.Connect(streamCtx)
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}

	c.setStream(stream)
	// Cancel before clearing the stream under sendMu so any in-flight Send can return.
	defer func() { cancelStream(); c.setStream(nil) }()

	regInfo, err := c.collector.CollectNodeInfo(streamCtx)
	if err != nil {
		return fmt.Errorf("collect node info: %w", err)
	}
	if err := c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_Register{Register: regInfo},
	}); err != nil {
		return fmt.Errorf("send register: %w", err)
	}

	metricsCancelCtx, cancelMetrics := context.WithCancel(streamCtx)
	defer cancelMetrics()

	errCh := make(chan error, 1)
	go c.metricsLoop(metricsCancelCtx)
	go func() {
		for {
			msg, recvErr := stream.Recv()
			if recvErr != nil {
				errCh <- recvErr
				return
			}
			c.handleServerMessage(streamCtx, msg)
		}
	}()

	select {
	case <-ctx.Done():
		// The cancelled stream context closes both directions. CloseSend races Send.
		return ctx.Err()
	case recvErr := <-errCh:
		if recvErr == io.EOF {
			return fmt.Errorf("server closed stream")
		}
		return recvErr
	}
}

func (c *StreamClient) metricsLoop(ctx context.Context) {
	// Send initial metric sample quickly after connect.
	c.pushMetrics(ctx, false)

	var tickCount int
	for {
		c.intervalMu.RLock()
		d := c.collectInterval
		c.intervalMu.RUnlock()

		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-c.intervalChangedCh:
			timer.Stop()
			continue
		case <-timer.C:
			tickCount++
			includePorts := tickCount%6 == 0
			c.pushMetrics(ctx, includePorts)
		}
	}
}

func (c *StreamClient) pushMetrics(ctx context.Context, includePorts bool) {
	rep, err := c.collector.CollectMetrics(ctx, includePorts)
	if err != nil {
		return
	}
	_ = c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_Metrics{Metrics: rep},
	})
}

func (c *StreamClient) handleServerMessage(ctx context.Context, msg *talospb.ServerMessage) {
	if msg == nil {
		return
	}
	switch p := msg.Payload.(type) {
	case *talospb.ServerMessage_RegisterAck:
		ack := p.RegisterAck
		if ack == nil || !ack.GetAccepted() {
			reason := "unknown"
			if ack != nil {
				reason = ack.GetMessage()
			}
			log.Printf("[stream] registration rejected by server: %s", reason)
			return
		}
		log.Printf("[stream] registered node %s successfully (%d services)", c.cfg.NodeID, len(ack.GetServices()))
		if ack.GetCollectIntervalSec() > 0 {
			c.setCollectInterval(int(ack.GetCollectIntervalSec()))
		}
		if c.supervisor != nil {
			c.supervisor.UpdateServices(ack.GetServices())
		}
		go c.flushHealBuffer()

	case *talospb.ServerMessage_SyncServices:
		if c.supervisor != nil && p.SyncServices != nil {
			log.Printf("[stream] synced %d service specs from server", len(p.SyncServices.GetServices()))
			c.supervisor.UpdateServices(p.SyncServices.GetServices())
		}

	case *talospb.ServerMessage_RunTask:
		if p.RunTask != nil {
			go c.executeRemoteTask(ctx, p.RunTask)
		}

	case *talospb.ServerMessage_CancelTask:
		if p.CancelTask != nil {
			c.cancelRemoteTask(p.CancelTask.GetTaskId())
		}

	case *talospb.ServerMessage_Control:
		c.handleControlCommand(ctx, p.Control)

	case *talospb.ServerMessage_LogRequest:
		if p.LogRequest != nil {
			go c.handleLogRead(msg.GetRequestId(), p.LogRequest)
		}

	case *talospb.ServerMessage_FileSync:
		if p.FileSync != nil {
			go c.handleFileSync(ctx, msg.GetRequestId(), p.FileSync)
		}
	}
}

func (c *StreamClient) setCollectInterval(sec int) {
	if sec <= 0 {
		return
	}
	c.intervalMu.Lock()
	c.collectInterval = time.Duration(sec) * time.Second
	c.intervalMu.Unlock()
	select {
	case c.intervalChangedCh <- struct{}{}:
	default:
	}
}

func (c *StreamClient) executeRemoteTask(parentCtx context.Context, cmd *talospb.RunTaskCommand) {
	timeout := time.Duration(cmd.GetTimeoutSec()) * time.Second
	if timeout <= 0 {
		timeout = time.Duration(c.cfg.DefaultTaskTimeoutSec) * time.Second
	}
	taskCtx, cancel := context.WithCancel(parentCtx)

	c.tasksMu.Lock()
	c.runningTasks[cmd.GetTaskId()] = cancel
	c.tasksMu.Unlock()

	defer func() {
		cancel()
		c.tasksMu.Lock()
		delete(c.runningTasks, cmd.GetTaskId())
		c.tasksMu.Unlock()
	}()

	c.SendTaskEvent(&talospb.TaskStreamEvent{
		TaskId:      cmd.GetTaskId(),
		Stage:       talospb.TaskStage_TASK_STAGE_STARTED,
		TimestampMs: time.Now().UnixMilli(),
	})

	res := c.exec.Execute(taskCtx, executor.ExecuteOptions{
		Command:   cmd.GetCommand(),
		WorkDir:   cmd.GetWorkDir(),
		RunAsUser: cmd.GetRunAsUser(),
		Env:       cmd.GetEnv(),
		Timeout:   timeout,
	}, func(streamName, line string) {
		stage := talospb.TaskStage_TASK_STAGE_STDOUT
		if streamName == "stderr" {
			stage = talospb.TaskStage_TASK_STAGE_STDERR
		}
		c.SendTaskEvent(&talospb.TaskStreamEvent{
			TaskId:      cmd.GetTaskId(),
			Stage:       stage,
			Chunk:       line,
			TimestampMs: time.Now().UnixMilli(),
		})
	})

	stage := talospb.TaskStage_TASK_STAGE_FINISHED
	if res.Cancelled {
		stage = talospb.TaskStage_TASK_STAGE_CANCELLED
	} else if res.Err != nil || res.ExitCode != 0 {
		stage = talospb.TaskStage_TASK_STAGE_FAILED
	}
	errMsg := ""
	if res.Err != nil {
		errMsg = res.Err.Error()
	}
	c.SendTaskEvent(&talospb.TaskStreamEvent{
		TaskId:      cmd.GetTaskId(),
		Stage:       stage,
		Chunk:       errMsg,
		ExitCode:    int32(res.ExitCode),
		DurationMs:  res.Duration.Milliseconds(),
		TimestampMs: time.Now().UnixMilli(),
	})
}

func (c *StreamClient) cancelRemoteTask(taskID string) {
	c.tasksMu.Lock()
	cancel, ok := c.runningTasks[taskID]
	c.tasksMu.Unlock()
	if ok {
		cancel()
	}
}

func (c *StreamClient) handleControlCommand(ctx context.Context, ctrl *talospb.ControlAgentCommand) {
	if ctrl == nil {
		return
	}
	if ctrl.GetHasMaintainMode() && c.supervisor != nil {
		c.supervisor.SetMaintainMode(ctrl.GetMaintainMode())
	}
	if ctrl.GetCollectIntervalSec() > 0 {
		c.setCollectInterval(int(ctrl.GetCollectIntervalSec()))
	}
	if ctrl.GetTriggerImmediateCheck() && c.supervisor != nil {
		c.supervisor.TriggerImmediateCheck()
	}
	if ctrl.GetRestartServiceName() != "" && c.supervisor != nil {
		if err := c.supervisor.RestartService(ctx, ctrl.GetRestartServiceName()); err != nil {
			log.Printf("[stream] restart service %q failed: %v", ctrl.GetRestartServiceName(), err)
		}
	}
}

func (c *StreamClient) handleLogRead(reqID string, req *talospb.LogReadRequest) {
	lines, truncated, err := logtail.ReadTail(
		req.GetFilePath(),
		int(req.GetTailLines()),
		req.GetKeyword(),
		int(req.GetMaxBytes()),
	)
	resp := &talospb.LogReadResponse{
		RequestId: reqID,
		FilePath:  req.GetFilePath(),
		Lines:     lines,
		Truncated: truncated,
	}
	if err != nil {
		resp.Error = err.Error()
	}
	_ = c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_LogResponse{LogResponse: resp},
	})
}

func (c *StreamClient) handleFileSync(ctx context.Context, reqID string, cmd *talospb.FileSyncCommand) {
	resp := &talospb.FileSyncResponse{
		RequestId:  reqID,
		TargetPath: cmd.GetTargetPath(),
	}

	target := filepath.Clean(cmd.GetTargetPath())
	if !filepath.IsAbs(target) {
		resp.Error = fmt.Sprintf("target_path must be absolute: %q", cmd.GetTargetPath())
		c.sendFileSyncResponse(resp)
		return
	}

	sum := sha256.Sum256(cmd.GetContent())
	actualHex := hex.EncodeToString(sum[:])
	resp.Sha256 = actualHex
	if cmd.GetSha256() != "" && !equalHex(cmd.GetSha256(), actualHex) {
		resp.Error = fmt.Sprintf("sha256 mismatch: expected %s, got %s", cmd.GetSha256(), actualHex)
		c.sendFileSyncResponse(resp)
		return
	}

	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0755); err != nil {
		resp.Error = fmt.Sprintf("create parent dir: %v", err)
		c.sendFileSyncResponse(resp)
		return
	}

	if cmd.GetBackupExisting() {
		if info, err := os.Stat(target); err == nil && !info.IsDir() {
			backupPath := fmt.Sprintf("%s.bak.%d", target, time.Now().Unix())
			if origData, readErr := os.ReadFile(target); readErr == nil {
				if writeErr := os.WriteFile(backupPath, origData, info.Mode()); writeErr == nil {
					resp.BackupPath = backupPath
				}
			}
		}
	}

	mode := os.FileMode(cmd.GetFileMode())
	if mode == 0 {
		mode = 0644
	}
	tmpPath := fmt.Sprintf("%s.talos.tmp.%d", target, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, cmd.GetContent(), mode); err != nil {
		resp.Error = fmt.Sprintf("write temp file: %v", err)
		c.sendFileSyncResponse(resp)
		return
	}
	if err := os.Chmod(tmpPath, mode); err != nil {
		_ = os.Remove(tmpPath)
		resp.Error = fmt.Sprintf("chmod temp file: %v", err)
		c.sendFileSyncResponse(resp)
		return
	}
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		resp.Error = fmt.Sprintf("rename temp file: %v", err)
		c.sendFileSyncResponse(resp)
		return
	}

	if cmd.GetPostCmd() != "" {
		res := c.exec.Execute(ctx, executor.ExecuteOptions{
			Command: cmd.GetPostCmd(),
			WorkDir: dir,
			Timeout: 30 * time.Second,
		}, nil)
		if res.Err != nil || res.ExitCode != 0 {
			resp.Error = fmt.Sprintf("file written but post_cmd failed (exit=%d): %s", res.ExitCode, res.Combined)
			c.sendFileSyncResponse(resp)
			return
		}
	}

	resp.Success = true
	c.sendFileSyncResponse(resp)
}

func (c *StreamClient) sendFileSyncResponse(resp *talospb.FileSyncResponse) {
	_ = c.sendMessage(&talospb.AgentMessage{
		NodeId:      c.cfg.NodeID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.AgentMessage_FileResponse{FileResponse: resp},
	})
}

func equalHex(a, b string) bool {
	return len(a) == len(b) && (a == b || osEqualFold(a, b))
}

func osEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'F' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'F' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}
