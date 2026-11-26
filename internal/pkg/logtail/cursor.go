package logtail

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

const maxIncrementalReadBytes = 4 * 1024 * 1024

type fileCursor struct {
	Dev         uint64
	Inode       uint64
	Offset      int64
	Initialized bool
}

// CursorManager tracks per-file inode and byte offset to scan only newly appended log lines.
type CursorManager struct {
	mu      sync.Mutex
	cursors map[string]*fileCursor
}

// NewCursorManager creates an empty CursorManager.
func NewCursorManager() *CursorManager {
	return &CursorManager{
		cursors: make(map[string]*fileCursor),
	}
}

// Reset removes cursor state for a given file path.
func (m *CursorManager) Reset(path string) {
	abs := filepath.Clean(path)
	m.mu.Lock()
	delete(m.cursors, abs)
	m.mu.Unlock()
}

// CheckNewMatches reads only newly appended lines since the previous check and returns the first keyword match.
// On first observation when fromStartOnInit is false, it positions the cursor at EOF to prevent re-triggering old errors.
func (m *CursorManager) CheckNewMatches(path string, keywords []string, fromStartOnInit bool) (matchedKeyword string, matchedLine string, newLines []string, err error) {
	abs := filepath.Clean(path)
	info, err := os.Stat(abs)
	if err != nil {
		return "", "", nil, err
	}
	dev, inode := fileIdentity(info)
	size := info.Size()

	m.mu.Lock()
	cur, ok := m.cursors[abs]
	if !ok {
		cur = &fileCursor{Dev: dev, Inode: inode}
		if !fromStartOnInit {
			cur.Offset = size
			cur.Initialized = true
			m.cursors[abs] = cur
			m.mu.Unlock()
			return "", "", nil, nil
		}
		cur.Offset = 0
		cur.Initialized = true
		m.cursors[abs] = cur
	}

	if cur.Dev != dev || cur.Inode != inode || size < cur.Offset {
		// File rotated or truncated.
		cur.Dev = dev
		cur.Inode = inode
		cur.Offset = 0
	}
	startOffset := cur.Offset
	m.mu.Unlock()

	if size <= startOffset {
		return "", "", nil, nil
	}

	f, err := os.Open(abs)
	if err != nil {
		return "", "", nil, err
	}
	defer f.Close()

	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return "", "", nil, fmt.Errorf("seek %s: %w", abs, err)
	}

	toRead := size - startOffset
	if toRead > maxIncrementalReadBytes {
		toRead = maxIncrementalReadBytes
	}

	limited := io.LimitReader(f, toRead)
	reader := bufio.NewReader(limited)

	var bytesRead int64
	for {
		line, readErr := reader.ReadString('\n')
		if len(line) > 0 {
			bytesRead += int64(len(line))
			cleanLine := strings.TrimRight(line, "\r\n")
			newLines = append(newLines, cleanLine)
			if matchedKeyword == "" {
				for _, kw := range keywords {
					kwTrim := strings.TrimSpace(kw)
					if kwTrim == "" {
						continue
					}
					if strings.Contains(cleanLine, kwTrim) {
						matchedKeyword = kwTrim
						matchedLine = cleanLine
						break
					}
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return "", "", newLines, readErr
		}
	}

	m.mu.Lock()
	if cur, exists := m.cursors[abs]; exists && cur.Dev == dev && cur.Inode == inode {
		cur.Offset = startOffset + bytesRead
	}
	m.mu.Unlock()

	return matchedKeyword, matchedLine, newLines, nil
}

func fileIdentity(info os.FileInfo) (dev uint64, inode uint64) {
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		return uint64(st.Dev), st.Ino
	}
	return 0, 0
}
