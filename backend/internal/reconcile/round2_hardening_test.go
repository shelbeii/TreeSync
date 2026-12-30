package reconcile

import (
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

func TestCanonicalizeDateText_ShortStringsNoPanic(t *testing.T) {
	// Previously lengths 11..18 panicked on trimmed[:19]
	inputs := []string{
		"2026-01-02T",
		"2026-01-02 12:34",
		"2026-01-02T12:34:5",
		"2026-01-02",
		"2026-01-02T00:00:00Z",
		"2026-01-02 00:00:00",
	}
	for _, in := range inputs {
		got := canonicalizeDateText(in)
		if !strings.HasPrefix(got, "2026-01-02") {
			t.Fatalf("unexpected canonical date for %q: %q", in, got)
		}
	}
}

func TestCanonicalValue_SubMicrosecondNoTrailingDotAndDateLogicalType(t *testing.T) {
	// 500ns truncates to 0 microseconds; must NOT leave a trailing '.'!
	tsSubMicro := time.Date(2026, 5, 1, 10, 20, 30, 500, time.UTC)
	gotV1 := CanonicalValue(tsSubMicro)
	if gotV1 != "2026-05-01 10:20:30" {
		t.Fatalf("expected no trailing dot for 500ns timestamp, got %q", gotV1)
	}
	_, gotV2 := CanonicalValueV2(tsSubMicro, storage.LogicalDateTime)
	if gotV2 != "2026-05-01 10:20:30" {
		t.Fatalf("expected V2 datetime without trailing dot, got %q", gotV2)
	}
	_, gotDate := CanonicalValueV2(tsSubMicro, storage.LogicalDate)
	if gotDate != "2026-05-01" {
		t.Fatalf("expected V2 LogicalDate to format YYYY-MM-DD, got %q", gotDate)
	}
	// Fractional string with sub-microsecond digits only
	if s := canonicalizeDateTimeText("2026-05-01 10:20:30.0000005"); s != "2026-05-01 10:20:30" {
		t.Fatalf("expected clean trim of sub-microsecond fraction, got %q", s)
	}
}
