package logtail

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	defaultTailLines = 100
	defaultMaxBytes  = 512 * 1024
	scanChunkSize    = 8 * 1024
)

var sensitiveExactPaths = map[string]struct{}{
	"/etc/shadow":  {},
	"/etc/gshadow": {},
	"/etc/sudoers": {},
}

// ValidateReadablePath blocks reading obvious secret files via remote log APIs.
func ValidateReadablePath(path string) error {
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return fmt.Errorf("log path must be absolute: %q", path)
	}
	if _, bad := sensitiveExactPaths[clean]; bad {
		return fmt.Errorf("access denied for sensitive path %q", clean)
	}
	lower := strings.ToLower(clean)
	if strings.Contains(lower, "/.ssh/") ||
		strings.HasSuffix(lower, ".key") ||
		strings.Contains(filepath.Base(lower), "id_rsa") ||
		strings.Contains(filepath.Base(lower), "id_ed25519") {
		return fmt.Errorf("access denied for private key path %q", clean)
	}
	return nil
}

// ReadTail safely reads up to maxLines from the end of a file, optionally filtering by keyword.
func ReadTail(path string, maxLines int, keyword string, maxBytes int) (lines []string, truncated bool, err error) {
	if err := ValidateReadablePath(path); err != nil {
		return nil, false, err
	}
	if maxLines <= 0 {
		maxLines = defaultTailLines
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxBytes
	}

	info, err := os.Stat(path)
	if err != nil {
		return nil, false, err
	}
	if info.IsDir() {
		return nil, false, fmt.Errorf("path %q is a directory", path)
	}
	size := info.Size()
	if size == 0 {
		return []string{}, false, nil
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()

	// When filtering by keyword, read a bounded tail window up to maxBytes so matches aren't lost.
	// Without keyword, stop early as soon as we have collected enough newline separators.
	var (
		offset    = size
		collected []byte
		readTotal int
		nlCount   int
	)

	for offset > 0 && readTotal < maxBytes {
		step := int64(scanChunkSize)
		if step > offset {
			step = offset
		}
		if readTotal+int(step) > maxBytes {
			step = int64(maxBytes - readTotal)
		}
		if step <= 0 {
			break
		}
		offset -= step
		buf := make([]byte, step)
		n, readErr := f.ReadAt(buf, offset)
		if readErr != nil && readErr != io.EOF {
			return nil, false, readErr
		}
		buf = buf[:n]
		readTotal += n

		for _, b := range buf {
			if b == '\n' {
				nlCount++
			}
		}
		collected = append(buf, collected...)

		if keyword == "" && nlCount > maxLines {
			break
		}
	}

	if offset > 0 {
		truncated = true
	}

	raw := strings.TrimRight(string(collected), "\r\n")
	if raw == "" {
		return []string{}, truncated, nil
	}
	allLines := strings.Split(raw, "\n")
	for i := range allLines {
		allLines[i] = strings.TrimRight(allLines[i], "\r")
	}

	// Drop potential partial first line if we started reading mid-file.
	if offset > 0 && len(allLines) > 1 {
		allLines = allLines[1:]
	}

	if keyword != "" {
		filtered := make([]string, 0, len(allLines))
		for _, l := range allLines {
			if strings.Contains(l, keyword) {
				filtered = append(filtered, l)
			}
		}
		allLines = filtered
	}

	if len(allLines) > maxLines {
		truncated = true
		allLines = allLines[len(allLines)-maxLines:]
	}
	return allLines, truncated, nil
}
