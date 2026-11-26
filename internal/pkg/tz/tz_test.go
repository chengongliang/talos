package tz

import (
	"testing"
	"time"
)

func TestLocationAndEnsureUTC8(t *testing.T) {
	loc := EnsureUTC8()
	if loc == nil {
		t.Fatal("expected non-nil location")
	}
	_, off := time.Now().In(loc).Zone()
	if off != 8*3600 {
		t.Fatalf("expected +08:00 offset (28800s), got %d", off)
	}
	if time.Local != loc {
		t.Fatalf("expected time.Local to match UTC+8 location")
	}
}

func TestInUTC8AndPtrInUTC8(t *testing.T) {
	utcTime := time.Date(2026, 11, 26, 6, 0, 0, 0, time.UTC)
	converted := InUTC8(utcTime)
	_, off := converted.Zone()
	if off != 8*3600 {
		t.Fatalf("expected +08:00 offset, got %d", off)
	}
	if converted.Hour() != 14 || converted.Minute() != 0 || converted.Second() != 0 {
		t.Fatalf("expected 14:00:00, got %s", converted.Format(time.RFC3339))
	}

	var zero time.Time
	if !InUTC8(zero).IsZero() {
		t.Fatal("expected zero time to stay zero")
	}

	if PtrInUTC8(nil) != nil {
		t.Fatal("expected nil pointer to stay nil")
	}
	ptr := PtrInUTC8(&utcTime)
	if ptr == nil || ptr.Hour() != 14 {
		t.Fatalf("expected converted pointer hour 14, got %+v", ptr)
	}
}

func TestEnsureMySQLDSNUTC8(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "no query",
			in:   "user:pass@tcp(127.0.0.1:3306)/talos",
			want: "user:pass@tcp(127.0.0.1:3306)/talos?parseTime=True&loc=Asia%2FShanghai",
		},
		{
			name: "existing query without loc",
			in:   "user:pass@tcp(127.0.0.1:3306)/talos?charset=utf8mb4",
			want: "user:pass@tcp(127.0.0.1:3306)/talos?charset=utf8mb4&loc=Asia%2FShanghai&parseTime=True",
		},
		{
			name: "password with special characters before slash",
			in:   "user:p@ss?/w/rd@tcp(127.0.0.1:3306)/talos?charset=utf8mb4",
			want: "user:p@ss?/w/rd@tcp(127.0.0.1:3306)/talos?charset=utf8mb4&loc=Asia%2FShanghai&parseTime=True",
		},
		{
			name: "preserve existing loc",
			in:   "user:pass@tcp(127.0.0.1:3306)/talos?charset=utf8mb4&loc=Local&parseTime=True",
			want: "user:pass@tcp(127.0.0.1:3306)/talos?charset=utf8mb4&loc=Local&parseTime=True",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EnsureMySQLDSNUTC8(tc.in)
			if got != tc.want {
				t.Fatalf("EnsureMySQLDSNUTC8(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
