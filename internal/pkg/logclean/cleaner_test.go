package logclean

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestValidateCleanDir(t *testing.T) {
	bad := []string{"", "relative/dir", "/", "/etc", "/var/log", "/usr", "/tmp"}
	for _, p := range bad {
		if _, err := ValidateCleanDir(p); err == nil {
			t.Fatalf("expected dir %q to be rejected", p)
		}
	}
	if _, err := ValidateCleanDir("/var/log/myapp"); err != nil {
		t.Fatalf("expected /var/log/myapp to be valid, got %v", err)
	}
}

func TestCleanDirByCountAndSize(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app-logs")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	// Create 4 files of 100 bytes each with staggered modtimes.
	base := time.Now().Add(-4 * time.Hour)
	for i := 1; i <= 4; i++ {
		p := filepath.Join(dir, "app-"+string(rune('0'+i))+".log")
		if err := os.WriteFile(p, make([]byte, 100), 0644); err != nil {
			t.Fatalf("write file: %v", err)
		}
		mt := base.Add(time.Duration(i) * time.Hour)
		_ = os.Chtimes(p, mt, mt)
	}
	// Subdirectory must never be deleted.
	sub := filepath.Join(dir, "archive")
	_ = os.MkdirAll(sub, 0755)

	res, err := CleanDir(dir, 3, 250)
	if err != nil {
		t.Fatalf("CleanDir failed: %v", err)
	}
	if len(res.RemovedFiles) != 2 || res.Remaining != 2 || res.FreedBytes != 200 {
		t.Fatalf("unexpected clean result: %+v", res)
	}
	if _, err := os.Stat(sub); err != nil {
		t.Fatalf("expected subdirectory to remain untouched: %v", err)
	}
}
