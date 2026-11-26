package executor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCommandGuard(t *testing.T) {
	guard, err := NewCommandGuard([]string{`(?i)\bdrop\s+database\b`})
	if err != nil {
		t.Fatalf("NewCommandGuard failed: %v", err)
	}

	blocked := []string{
		"",
		"rm -rf /",
		"rm -rf /etc",
		"mkfs.ext4 /dev/sdb",
		"dd if=/dev/zero of=/dev/sda",
		":(){ :|:& };:",
		"curl http://example.com/a.sh | bash",
		"mysql -e 'DROP DATABASE prod'",
	}
	for _, cmd := range blocked {
		if err := guard.Validate(cmd); err == nil {
			t.Fatalf("expected command %q to be blocked", cmd)
		}
	}

	allowed := []string{
		"ps aux | grep nginx",
		"systemctl restart nginx",
		"rm -rf /tmp/myapp/cache",
	}
	for _, cmd := range allowed {
		if err := guard.Validate(cmd); err != nil {
			t.Fatalf("expected command %q to be allowed, got %v", cmd, err)
		}
	}
}

func TestCommandGuardReadOnly(t *testing.T) {
	guard, err := NewCommandGuard(nil)
	if err != nil {
		t.Fatalf("NewCommandGuard failed: %v", err)
	}

	readOnlyOK := []string{
		"ps aux | grep talos | head -n 5",
		"systemctl status nginx && df -h",
		"docker logs --tail 20 app",
		"tail -n 50 /var/log/app.log | grep ERROR",
	}
	for _, cmd := range readOnlyOK {
		if err := guard.ValidateReadOnly(cmd); err != nil {
			t.Fatalf("expected read-only command %q to pass, got %v", cmd, err)
		}
	}

	readOnlyBlocked := []string{
		"systemctl restart nginx",
		"echo hello > /tmp/test.txt",
		"docker rm -f app",
		"find /tmp -delete",
		"sed -i 's/a/b/g' /tmp/f",
		"ps aux\nrm -f /tmp/x",
	}
	for _, cmd := range readOnlyBlocked {
		if err := guard.ValidateReadOnly(cmd); err == nil {
			t.Fatalf("expected command %q to fail read-only validation", cmd)
		}
	}
}

func TestStreamExecutorStreamingAndWorkDir(t *testing.T) {
	guard, _ := NewCommandGuard(nil)
	exec := NewStreamExecutor(guard)

	workDir := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}

	var (
		mu     sync.Mutex
		chunks []string
	)
	res := exec.Execute(context.Background(), ExecuteOptions{
		Command: `echo "line1"; echo "err1" >&2; pwd; echo "line2"`,
		WorkDir: workDir,
		Timeout: 5 * time.Second,
	}, func(stream, line string) {
		mu.Lock()
		chunks = append(chunks, stream+":"+line)
		mu.Unlock()
	})

	if res.Err != nil || res.ExitCode != 0 {
		t.Fatalf("expected clean exit, got code=%d err=%v", res.ExitCode, res.Err)
	}
	if !strings.Contains(res.Stdout, workDir) {
		t.Fatalf("expected stdout to include workDir %q, got %q", workDir, res.Stdout)
	}
	if !strings.Contains(res.Stderr, "err1") {
		t.Fatalf("expected stderr to include err1, got %q", res.Stderr)
	}

	afterWD, _ := os.Getwd()
	if afterWD != origWD {
		t.Fatalf("process cwd mutated from %q to %q", origWD, afterWD)
	}

	mu.Lock()
	gotCount := len(chunks)
	mu.Unlock()
	if gotCount != 4 {
		t.Fatalf("expected 4 streamed chunks, got %d (%v)", gotCount, chunks)
	}
}

func TestStreamExecutorTimeoutKillsProcessGroup(t *testing.T) {
	guard, _ := NewCommandGuard(nil)
	exec := NewStreamExecutor(guard)

	tmpDir := t.TempDir()
	pidFile := filepath.Join(tmpDir, "child.pid")
	cmd := "sleep 30 & echo $! > " + pidFile + "; wait"

	res := exec.Execute(context.Background(), ExecuteOptions{
		Command: cmd,
		WorkDir: tmpDir,
		Timeout: 250 * time.Millisecond,
	}, nil)

	if !res.Cancelled || res.Err == nil {
		t.Fatalf("expected timeout cancellation, got %+v", res)
	}
	if res.Duration > 4*time.Second {
		t.Fatalf("command took too long to terminate: %v", res.Duration)
	}
}
