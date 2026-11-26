package logclean

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var forbiddenDirs = map[string]struct{}{
	"/":        {},
	"/bin":     {},
	"/boot":    {},
	"/dev":     {},
	"/etc":     {},
	"/home":    {},
	"/lib":     {},
	"/lib64":   {},
	"/opt":     {},
	"/proc":    {},
	"/root":    {},
	"/run":     {},
	"/sbin":    {},
	"/sys":     {},
	"/tmp":     {},
	"/usr":     {},
	"/var":     {},
	"/var/log": {},
}

// CleanResult summarizes removed files and remaining footprint.
type CleanResult struct {
	RemovedFiles []string
	FreedBytes   int64
	Remaining    int
}

type fileItem struct {
	path    string
	size    int64
	modTime time.Time
}

// ValidateCleanDir protects critical system directories from accidental deletion.
func ValidateCleanDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("log clean directory is empty")
	}
	clean := filepath.Clean(dir)
	if !filepath.IsAbs(clean) {
		return "", fmt.Errorf("log clean directory must be absolute: %q", dir)
	}
	if _, forbidden := forbiddenDirs[clean]; forbidden {
		return "", fmt.Errorf("refusing to clean protected system directory %q", clean)
	}
	parts := strings.Split(strings.Trim(clean, string(filepath.Separator)), string(filepath.Separator))
	if len(parts) < 2 {
		return "", fmt.Errorf("log clean directory %q is too shallow", clean)
	}
	return clean, nil
}

// CleanDir removes oldest regular files until both maxFiles and maxSizeBytes limits are satisfied.
func CleanDir(dir string, maxFiles int, maxSizeBytes int64) (CleanResult, error) {
	var res CleanResult
	if maxFiles <= 0 && maxSizeBytes <= 0 {
		return res, nil
	}

	clean, err := ValidateCleanDir(dir)
	if err != nil {
		return res, err
	}

	entries, err := os.ReadDir(clean)
	if err != nil {
		return res, err
	}

	items := make([]fileItem, 0, len(entries))
	var totalSize int64
	for _, entry := range entries {
		// Only manage regular files; never touch subdirectories or symlinks.
		if !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil || info == nil {
			continue
		}
		items = append(items, fileItem{
			path:    filepath.Join(clean, entry.Name()),
			size:    info.Size(),
			modTime: info.ModTime(),
		})
		totalSize += info.Size()
	}

	// Oldest files first.
	sort.Slice(items, func(i, j int) bool {
		if items[i].modTime.Equal(items[j].modTime) {
			return items[i].path < items[j].path
		}
		return items[i].modTime.Before(items[j].modTime)
	})

	remaining := len(items)
	for _, item := range items {
		countOK := maxFiles <= 0 || remaining <= maxFiles
		sizeOK := maxSizeBytes <= 0 || totalSize <= maxSizeBytes
		if countOK && sizeOK {
			break
		}
		if err := os.Remove(item.path); err != nil && !os.IsNotExist(err) {
			return res, fmt.Errorf("remove %s: %w", item.path, err)
		}
		res.RemovedFiles = append(res.RemovedFiles, item.path)
		res.FreedBytes += item.size
		totalSize -= item.size
		remaining--
	}
	res.Remaining = remaining
	return res, nil
}
