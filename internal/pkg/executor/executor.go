package executor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultMaxOutputBytes = 256 * 1024
	defaultMaxLineBytes   = 1024 * 1024
)

// ExecuteOptions configures a single streaming command execution.
type ExecuteOptions struct {
	Command        string
	WorkDir        string
	RunAsUser      string
	Env            map[string]string
	Timeout        time.Duration
	MaxOutputBytes int
	MaxLineBytes   int
}

// ChunkCallback receives streamed output line by line ("stdout" or "stderr").
type ChunkCallback func(stream string, line string)

// ExecuteResult summarizes a completed command execution.
type ExecuteResult struct {
	ExitCode  int
	Stdout    string
	Stderr    string
	Combined  string
	Truncated bool
	Duration  time.Duration
	Cancelled bool
	Err       error
}

// StreamExecutor executes shell commands with live line streaming and safe process-group cleanup.
type StreamExecutor struct {
	guard *CommandGuard
}

// NewStreamExecutor creates an executor backed by an optional CommandGuard.
func NewStreamExecutor(guard *CommandGuard) *StreamExecutor {
	return &StreamExecutor{guard: guard}
}

// Execute runs the command using cmd.Dir (never os.Chdir), streams stdout/stderr chunks, and cleans up process trees on timeout/cancel.
func (e *StreamExecutor) Execute(ctx context.Context, opts ExecuteOptions, onChunk ChunkCallback) ExecuteResult {
	start := time.Now()
	res := ExecuteResult{ExitCode: -1}

	if e.guard != nil {
		if err := e.guard.Validate(opts.Command); err != nil {
			res.Err = err
			res.Duration = time.Since(start)
			return res
		}
	} else if strings.TrimSpace(opts.Command) == "" {
		res.Err = errors.New("command must not be empty")
		res.Duration = time.Since(start)
		return res
	}

	if opts.WorkDir != "" {
		info, err := os.Stat(opts.WorkDir)
		if err != nil {
			res.Err = fmt.Errorf("invalid work_dir %q: %w", opts.WorkDir, err)
			res.Duration = time.Since(start)
			return res
		}
		if !info.IsDir() {
			res.Err = fmt.Errorf("work_dir %q is not a directory", opts.WorkDir)
			res.Duration = time.Since(start)
			return res
		}
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}

	cmd, err := buildShellCommand(runCtx, opts.Command)
	if err != nil {
		res.Err = err
		res.Duration = time.Since(start)
		return res
	}
	if opts.WorkDir != "" {
		cmd.Dir = opts.WorkDir
	}

	if len(opts.Env) > 0 {
		env := os.Environ()
		for k, v := range opts.Env {
			env = append(env, fmt.Sprintf("%s=%s", k, v))
		}
		cmd.Env = env
	}

	if err := configureProcessAttr(cmd, opts.RunAsUser); err != nil {
		res.Err = err
		res.Duration = time.Since(start)
		return res
	}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		res.Err = fmt.Errorf("create stdout pipe: %w", err)
		res.Duration = time.Since(start)
		return res
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		res.Err = fmt.Errorf("create stderr pipe: %w", err)
		res.Duration = time.Since(start)
		return res
	}

	if err := cmd.Start(); err != nil {
		res.Err = fmt.Errorf("start command: %w", err)
		res.Duration = time.Since(start)
		return res
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}

	maxOut := opts.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = defaultMaxOutputBytes
	}
	maxLine := opts.MaxLineBytes
	if maxLine <= 0 {
		maxLine = defaultMaxLineBytes
	}

	var (
		bufMu     sync.Mutex
		stdoutBuf strings.Builder
		stderrBuf strings.Builder
		combBuf   strings.Builder
		totalLen  int
		truncated bool
	)

	appendLine := func(streamName, line string) {
		bufMu.Lock()
		if totalLen < maxOut {
			remain := maxOut - totalLen
			chunk := line
			if len(chunk)+1 > remain {
				if remain > 0 {
					chunk = chunk[:remain]
				} else {
					chunk = ""
				}
				truncated = true
			}
			if chunk != "" {
				if streamName == "stderr" {
					stderrBuf.WriteString(chunk)
					stderrBuf.WriteByte('\n')
				} else {
					stdoutBuf.WriteString(chunk)
					stdoutBuf.WriteByte('\n')
				}
				combBuf.WriteString(chunk)
				combBuf.WriteByte('\n')
				totalLen += len(chunk) + 1
			}
		} else {
			truncated = true
		}
		bufMu.Unlock()

		if onChunk != nil {
			onChunk(streamName, line)
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		readPipeLines(stdoutPipe, maxLine, func(line string) {
			appendLine("stdout", line)
		})
	}()
	go func() {
		defer wg.Done()
		readPipeLines(stderrPipe, maxLine, func(line string) {
			appendLine("stderr", line)
		})
	}()

	wg.Wait()
	waitErr := cmd.Wait()
	if runCtx.Err() != nil && pid > 0 {
		killProcessGroup(pid)
	}

	res.Duration = time.Since(start)
	bufMu.Lock()
	res.Stdout = strings.TrimRight(stdoutBuf.String(), "\n")
	res.Stderr = strings.TrimRight(stderrBuf.String(), "\n")
	res.Combined = strings.TrimRight(combBuf.String(), "\n")
	res.Truncated = truncated
	bufMu.Unlock()

	if runCtx.Err() != nil {
		res.Cancelled = true
		res.Err = runCtx.Err()
		if exitErr, ok := waitErr.(*exec.ExitError); ok {
			res.ExitCode = exitErr.ExitCode()
		}
		return res
	}

	if waitErr != nil {
		res.Err = waitErr
		if exitErr, ok := waitErr.(*exec.ExitError); ok {
			res.ExitCode = exitErr.ExitCode()
		}
		return res
	}

	res.ExitCode = 0
	return res
}

func buildShellCommand(ctx context.Context, command string) (*exec.Cmd, error) {
	if runtime.GOOS == "windows" {
		cmd := exec.CommandContext(ctx, "cmd", "/C", command)
		cmd.WaitDelay = 2 * time.Second
		return cmd, nil
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	cmd.WaitDelay = 2 * time.Second
	return cmd, nil
}

func configureProcessAttr(cmd *exec.Cmd, runAsUser string) error {
	if runtime.GOOS == "windows" {
		if runAsUser != "" {
			return errors.New("run_as_user is not supported on windows")
		}
		return nil
	}

	attr := &syscall.SysProcAttr{
		Setpgid: true,
	}

	if runAsUser != "" {
		u, err := user.Lookup(runAsUser)
		if err != nil {
			return fmt.Errorf("lookup user %q: %w", runAsUser, err)
		}
		cur, err := user.Current()
		if err == nil && cur.Username != runAsUser && os.Geteuid() != 0 {
			return fmt.Errorf("cannot switch to user %q without root privileges", runAsUser)
		}
		if os.Geteuid() == 0 {
			uid, err := strconv.ParseUint(u.Uid, 10, 32)
			if err != nil {
				return fmt.Errorf("parse uid %q: %w", u.Uid, err)
			}
			gid, err := strconv.ParseUint(u.Gid, 10, 32)
			if err != nil {
				return fmt.Errorf("parse gid %q: %w", u.Gid, err)
			}
			attr.Credential = &syscall.Credential{
				Uid: uint32(uid),
				Gid: uint32(gid),
			}
		}
	}

	cmd.SysProcAttr = attr
	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	return nil
}

func killProcessGroup(pid int) {
	if runtime.GOOS == "windows" || pid <= 0 {
		return
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

func readPipeLines(r io.Reader, maxLineBytes int, handle func(string)) {
	reader := bufio.NewReaderSize(r, 16*1024)
	var lineBuf strings.Builder
	for {
		frag, isPrefix, err := reader.ReadLine()
		if len(frag) > 0 {
			if lineBuf.Len() < maxLineBytes {
				remain := maxLineBytes - lineBuf.Len()
				if len(frag) > remain {
					lineBuf.Write(frag[:remain])
				} else {
					lineBuf.Write(frag)
				}
			}
		}
		if !isPrefix && (len(frag) > 0 || lineBuf.Len() > 0) {
			handle(lineBuf.String())
			lineBuf.Reset()
		}
		if err != nil {
			if lineBuf.Len() > 0 {
				handle(lineBuf.String())
				lineBuf.Reset()
			}
			return
		}
	}
}
