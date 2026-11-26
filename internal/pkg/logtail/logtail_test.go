package logtail

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCursorManagerNoDuplicateTriggerAndRotation(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "app.log")

	if err := os.WriteFile(logPath, []byte("2026-01-01 ERROR old error before start\n"), 0644); err != nil {
		t.Fatalf("write initial log: %v", err)
	}

	cm := NewCursorManager()
	keywords := []string{"ERROR", "FATAL"}

	// Initial check should seek to EOF and ignore old errors.
	kw, _, _, err := cm.CheckNewMatches(logPath, keywords, false)
	if err != nil {
		t.Fatalf("initial CheckNewMatches failed: %v", err)
	}
	if kw != "" {
		t.Fatalf("expected no trigger on historical error, got %q", kw)
	}

	// Append a new error line -> should match once.
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	_, _ = f.WriteString("2026-01-01 INFO normal\n2026-01-01 ERROR db timeout\n")
	_ = f.Close()

	kw, line, newLines, err := cm.CheckNewMatches(logPath, keywords, false)
	if err != nil {
		t.Fatalf("second CheckNewMatches failed: %v", err)
	}
	if kw != "ERROR" || !strings.Contains(line, "db timeout") || len(newLines) != 2 {
		t.Fatalf("unexpected match result: kw=%q line=%q newLines=%v", kw, line, newLines)
	}

	// Next check with no new writes -> must not re-trigger.
	kw, _, newLines, err = cm.CheckNewMatches(logPath, keywords, false)
	if err != nil {
		t.Fatalf("third CheckNewMatches failed: %v", err)
	}
	if kw != "" || len(newLines) != 0 {
		t.Fatalf("expected no duplicate trigger, got kw=%q lines=%v", kw, newLines)
	}

	// Simulate log rotation (rename old, create new with FATAL).
	rotated := filepath.Join(dir, "app.log.1")
	if err := os.Rename(logPath, rotated); err != nil {
		t.Fatalf("rename log: %v", err)
	}
	if err := os.WriteFile(logPath, []byte("2026-01-01 FATAL oom panic\n"), 0644); err != nil {
		t.Fatalf("write rotated log: %v", err)
	}

	kw, line, _, err = cm.CheckNewMatches(logPath, keywords, false)
	if err != nil {
		t.Fatalf("rotated CheckNewMatches failed: %v", err)
	}
	if kw != "FATAL" || !strings.Contains(line, "oom panic") {
		t.Fatalf("expected FATAL on rotated log, got kw=%q line=%q", kw, line)
	}
}

func TestReadTailBoundsAndSecurity(t *testing.T) {
	if _, _, err := ReadTail("/etc/shadow", 10, "", 1024); err == nil {
		t.Fatal("expected /etc/shadow access to be denied")
	}
	if _, _, err := ReadTail("relative.log", 10, "", 1024); err == nil {
		t.Fatal("expected relative path to be denied")
	}

	dir := t.TempDir()
	logPath := filepath.Join(dir, "big.log")
	var sb strings.Builder
	for i := 1; i <= 50; i++ {
		level := "INFO"
		if i%10 == 0 {
			level = "ERROR"
		}
		sb.WriteString(fmt.Sprintf("line-%02d %s payload\n", i, level))
	}
	if err := os.WriteFile(logPath, []byte(sb.String()), 0644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	lines, _, err := ReadTail(logPath, 5, "", 0)
	if err != nil {
		t.Fatalf("ReadTail failed: %v", err)
	}
	if len(lines) != 5 || !strings.HasPrefix(lines[0], "line-46") || !strings.HasPrefix(lines[4], "line-50") {
		t.Fatalf("unexpected tail lines: %v", lines)
	}

	errLines, _, err := ReadTail(logPath, 2, "ERROR", 0)
	if err != nil {
		t.Fatalf("ReadTail keyword failed: %v", err)
	}
	if len(errLines) != 2 || !strings.HasPrefix(errLines[0], "line-40") || !strings.HasPrefix(errLines[1], "line-50") {
		t.Fatalf("unexpected filtered lines: %v", errLines)
	}
}
