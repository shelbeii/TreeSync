package transport

import (
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"
)

const (
	HeaderNodeID    = "X-TreeSync-Node"
	HeaderTimestamp = "X-TreeSync-Timestamp"
	HeaderSignature = "X-TreeSync-Signature"
)

// SignRequest computes an HMAC-SHA256 signature over (nodeID, timestamp, method, path, body)
// and attaches authentication headers to req.
func SignRequest(req *http.Request, secret, nodeID string, body []byte) {
	if secret == "" {
		return
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	sig := computeHMAC(secret, nodeID, ts, req.Method, req.URL.RequestURI(), body)
	req.Header.Set(HeaderNodeID, nodeID)
	req.Header.Set(HeaderTimestamp, ts)
	req.Header.Set(HeaderSignature, sig)
}

// VerifyRequest validates HMAC-SHA256 authentication headers.
// Uses a wide ±24h clock-skew window because offline/intranet field servers frequently drift
// tens of minutes without NTP; per-event idempotency (_sync_applied_events) prevents replay impact.
func VerifyRequest(req *http.Request, secret string, body []byte) error {
	if secret == "" {
		return nil
	}
	nodeID := req.Header.Get(HeaderNodeID)
	tsStr := req.Header.Get(HeaderTimestamp)
	sig := req.Header.Get(HeaderSignature)
	if nodeID == "" || tsStr == "" || sig == "" {
		return fmt.Errorf("missing TreeSync auth headers")
	}
	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid timestamp header")
	}
	if math.Abs(float64(time.Now().Unix()-ts)) > 86400 {
		return fmt.Errorf("request timestamp outside 24h clock-skew window (delta=%.0fs)", float64(time.Now().Unix()-ts))
	}
	expected := computeHMAC(secret, nodeID, tsStr, req.Method, req.URL.RequestURI(), body)
	if !hmac.Equal([]byte(expected), []byte(sig)) {
		return fmt.Errorf("invalid HMAC signature from node %s", nodeID)
	}
	return nil
}

func computeHMAC(secret, nodeID, ts, method, uri string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(nodeID))
	mac.Write([]byte("|"))
	mac.Write([]byte(ts))
	mac.Write([]byte("|"))
	mac.Write([]byte(method))
	mac.Write([]byte("|"))
	mac.Write([]byte(uri))
	mac.Write([]byte("|"))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// GzipCompress compresses payload bytes using gzip.
func GzipCompress(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ReadMaybeGzip transparently reads a possibly gzip-encoded HTTP request/response body.
func ReadMaybeGzip(r io.Reader, contentEncoding string) ([]byte, error) {
	if contentEncoding == "gzip" {
		gr, err := gzip.NewReader(r)
		if err != nil {
			return nil, err
		}
		defer gr.Close()
		return io.ReadAll(gr)
	}
	return io.ReadAll(r)
}
