package transport

import (
	"bytes"
	"compress/gzip"
	"errors"
	"testing"
)

func TestDeepAudit_AdminWritePathsIncludeEdgeEndpoints(t *testing.T) {
	for _, p := range []string{"/api/v1/sync/edge/repair", "/api/v1/sync/edge/checkpoint"} {
		if methods := AdminWriteMethods(p); len(methods) == 0 {
			t.Fatalf("expected %q to be registered in AdminWriteMethods for HMAC admin protection", p)
		}
	}
}

func TestDeepAudit_GzipBodyLimitFramingSlackAndOversize413(t *testing.T) {
	// Small payload compressed with gzip has ~20+ bytes of framing overhead:
	// with maxBytes=24, raw payload `{"ok":true}` (11 bytes) compresses to >24 bytes and must still succeed!
	rawSmall := []byte(`{"ok":true}`)
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, _ = zw.Write(rawSmall)
	_ = zw.Close()

	got, err := ReadMaybeGzipLimited(bytes.NewReader(gzBuf.Bytes()), "GZIP", 24)
	if err != nil {
		t.Fatalf("expected small valid gzip payload to succeed with framing slack, got: %v", err)
	}
	if string(got) != string(rawSmall) {
		t.Fatalf("unexpected decoded payload: %q", string(got))
	}

	// Decompressed payload exceeding maxBytes MUST fail with PayloadTooLargeError!
	bigRaw := bytes.Repeat([]byte("a"), 2048)
	var gzBig bytes.Buffer
	zw2 := gzip.NewWriter(&gzBig)
	_, _ = zw2.Write(bigRaw)
	_ = zw2.Close()

	_, err = ReadMaybeGzipLimited(bytes.NewReader(gzBig.Bytes()), "gzip", 512)
	if err == nil {
		t.Fatal("expected oversized decompressed gzip body to fail")
	}
	var tooLarge *PayloadTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("expected PayloadTooLargeError, got %T: %v", err, err)
	}
}
