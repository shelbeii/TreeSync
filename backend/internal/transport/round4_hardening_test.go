package transport

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/treesync/treesync/internal/model"
)

func TestRound4_PreCheckAuthHeadersRejectsMalformedSignatureFormat(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/sync/push", nil)
	SignRequest(req, "secret", "node-a", []byte("{}"))
	req.Header.Set(HeaderSignature, "zzzz-not-hex")
	if err := PreCheckAuthHeadersWithMaxSkew(req, "secret", DefaultMaxSkew); err == nil {
		t.Fatalf("expected malformed X-TreeSync-Signature to fail PreCheckAuthHeaders")
	}

	// Valid 64-hex signature passes pre-check
	SignRequest(req, "secret", "node-a", []byte("{}"))
	if err := PreCheckAuthHeadersWithMaxSkew(req, "secret", DefaultMaxSkew); err != nil {
		t.Fatalf("expected valid signed request to pass PreCheckAuthHeaders, got %v", err)
	}

	// Malformed X-TreeSync-Request-Signature also fails pre-check
	req.Header.Set(HeaderRequestSignature, "12345")
	if err := PreCheckAuthHeadersWithMaxSkew(req, "secret", DefaultMaxSkew); err == nil {
		t.Fatalf("expected malformed X-TreeSync-Request-Signature to fail PreCheckAuthHeaders")
	}
}

func TestRound4_ReadMaybeGzipLimitedLargeCapEnforcesBoundary(t *testing.T) {
	// Test >1MB chunked cap-bounded reader path (both exact fit and +1 byte overflow)
	const limit int64 = 1500 * 1024 // 1.5 MiB
	payloadExact := bytes.Repeat([]byte("A"), int(limit))
	var gzExact bytes.Buffer
	zw := gzip.NewWriter(&gzExact)
	_, _ = zw.Write(payloadExact)
	_ = zw.Close()

	got, err := ReadMaybeGzipLimited(bytes.NewReader(gzExact.Bytes()), "gzip", limit)
	if err != nil {
		t.Fatalf("expected exact-limit gzip payload to succeed, got %v", err)
	}
	if int64(len(got)) != limit {
		t.Fatalf("expected %d bytes, got %d", limit, len(got))
	}

	// +1 byte over limit MUST fail with PayloadTooLargeError
	payloadOver := bytes.Repeat([]byte("B"), int(limit)+1)
	var gzOver bytes.Buffer
	zw2 := gzip.NewWriter(&gzOver)
	_, _ = zw2.Write(payloadOver)
	_ = zw2.Close()

	_, err = ReadMaybeGzipLimited(bytes.NewReader(gzOver.Bytes()), "gzip", limit)
	if err == nil {
		t.Fatalf("expected oversized gzip payload to fail")
	}
	var ptl *PayloadTooLargeError
	if !errors.As(err, &ptl) {
		t.Fatalf("expected *PayloadTooLargeError, got %T: %v", err, err)
	}
}

func TestRound4_TunnelHubRejectsPerMessageDeflateDecompressionBomb(t *testing.T) {
	var applied int
	hub := NewTunnelHub("node-server", "bomb-secret", func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		applied += len(events)
		return &model.PushResponse{NodeID: "node-server", Applied: len(events)}, nil
	})
	// Configure small 4 KiB decompressed limit on the TunnelHub
	hub.SetMaxMsgBytes(4096)
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.HandleAccept(w, r)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/v1/sync/tunnel?peer_id=node-client"
	dialer := websocket.Dialer{
		EnableCompression: true,
		HandshakeTimeout:  5 * time.Second,
	}
	hdr := http.Header{}
	dummyReq, _ := http.NewRequest(http.MethodGet, wsURL, nil)
	SignRequest(dummyReq, "bomb-secret", "node-client", nil)
	hdr.Set(HeaderNodeID, dummyReq.Header.Get(HeaderNodeID))
	hdr.Set(HeaderTimestamp, dummyReq.Header.Get(HeaderTimestamp))
	hdr.Set(HeaderSignature, dummyReq.Header.Get(HeaderSignature))

	conn, _, err := dialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("websocket dial: %v", err)
	}
	defer conn.Close()
	conn.EnableWriteCompression(true)
	_ = conn.SetCompressionLevel(9)

	// Send a highly compressible 128 KiB JSON frame (~250 bytes on wire under permessage-deflate,
	// well under 4 KiB compressed wire size, but 32x over the 4 KiB decompressed limit!).
	bomb := `{"type":"push","from_node_id":"node-client","events":[{"event_id":"` + strings.Repeat("X", 128*1024) + `"}]}`
	if err := conn.WriteMessage(websocket.TextMessage, []byte(bomb)); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}

	// Server MUST close the connection with CloseMessageTooBig instead of allocating 128 KiB!
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, readErr := conn.ReadMessage()
	if readErr == nil {
		t.Fatalf("expected server to reject permessage-deflate decompression bomb and close connection")
	}
	var closeErr *websocket.CloseError
	if errors.As(readErr, &closeErr) {
		if closeErr.Code != websocket.CloseMessageTooBig {
			t.Fatalf("expected CloseMessageTooBig (%d), got close code %d (%s)", websocket.CloseMessageTooBig, closeErr.Code, closeErr.Text)
		}
	}
	if applied != 0 {
		t.Fatalf("bomb frame must not be dispatched to applyFn, applied=%d", applied)
	}
}
