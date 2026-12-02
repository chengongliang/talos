package tz

import (
	"net/url"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"
)

var (
	shanghaiOnce sync.Once
	shanghaiLoc  *time.Location
	localOnce    sync.Once
)

// Location returns the Asia/Shanghai (UTC+8) location, falling back to fixed +08:00 if tzdata lookup fails.
func Location() *time.Location {
	shanghaiOnce.Do(func() {
		loc, err := time.LoadLocation("Asia/Shanghai")
		if err != nil {
			loc = time.FixedZone("CST", 8*3600)
		}
		shanghaiLoc = loc
	})
	return shanghaiLoc
}

// EnsureUTC8 pins time.Local to Asia/Shanghai (UTC+8) once and returns the location.
func EnsureUTC8() *time.Location {
	loc := Location()
	localOnce.Do(func() {
		time.Local = loc
	})
	return loc
}

// Now returns the current time in Asia/Shanghai (UTC+8).
func Now() time.Time {
	return time.Now().In(Location())
}

// InUTC8 converts non-zero times to Asia/Shanghai (UTC+8) and leaves zero times unchanged.
func InUTC8(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.In(Location())
}

// PtrInUTC8 converts a non-nil time pointer to Asia/Shanghai (UTC+8).
func PtrInUTC8(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := InUTC8(*t)
	return &v
}

// EnsureMySQLDSNUTC8 ensures parseTime=True and loc=Asia/Shanghai query parameters on a MySQL DSN
// without parsing credentials (passwords may contain '@', '/', '?', etc.).
func EnsureMySQLDSNUTC8(dsn string) string {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return ""
	}
	slash := strings.LastIndex(trimmed, "/")
	if slash < 0 {
		return trimmed
	}
	qIdx := strings.Index(trimmed[slash:], "?")
	if qIdx < 0 {
		return trimmed + "?parseTime=True&loc=Asia%2FShanghai"
	}
	splitAt := slash + qIdx
	base := trimmed[:splitAt]
	rawQuery := trimmed[splitAt+1:]
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return trimmed
	}
	if q.Get("parseTime") == "" {
		q.Set("parseTime", "True")
	}
	if q.Get("loc") == "" {
		q.Set("loc", "Asia/Shanghai")
	}
	return base + "?" + q.Encode()
}
