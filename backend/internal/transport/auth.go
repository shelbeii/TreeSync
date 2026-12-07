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
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	gzipBufPool = sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, 8192))
		},
	}
	gzipWriterPool = sync.Pool{
		New: func() any {
			// BestSpeed (level 1) cuts GZIP CPU by 3x-4x on JSON batches while retaining ~85% compression ratio.
			w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
			return w
		},
	}
	gzipReaderPool = sync.Pool{}
)

const (
	HeaderNodeID    = "X-TreeSync-Node"
	HeaderTimestamp = "X-TreeSync-Timestamp"
	HeaderSignature = "X-TreeSync-Signature"

	// DefaultMaxBodyBytes caps decoded HTTP/GZIP payloads (32MB) to prevent GZIP-bomb OOM attacks.
	DefaultMaxBodyBytes int64 = 32 * 1024 * 1024
)

// SignRequest computes an HMAC-SHA256 signature over (nodeID, timestamp, method, path, body)
// and attaches authentication headers to req. Always attaches X-TreeSync-Node when nodeID is non-empty
// so mTLS-only deployments (empty cluster_secret + verify_peer_identity) carry caller identity.
func SignRequest(req *http.Request, secret, nodeID string, body []byte) {
	if nodeID != "" {
		req.Header.Set(HeaderNodeID, nodeID)
	}
	if secret == "" {
		return
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	sig := computeHMAC(secret, nodeID, ts, req.Method, req.URL.RequestURI(), body)
	req.Header.Set(HeaderTimestamp, ts)
	req.Header.Set(HeaderSignature, sig)
}

// PreCheckAuthHeaders performs a cheap header presence & timestamp check BEFORE decompressing
// HTTP/GZIP request bodies, preventing unauthenticated GZIP-decompression CPU/RAM exhaustion.
func PreCheckAuthHeaders(req *http.Request, secret string) error {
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
	return nil
}

// VerifyRequest validates HMAC-SHA256 authentication headers against a single secret.
// Uses a wide ±24h clock-skew window because offline/intranet field servers frequently drift
// tens of minutes without NTP; per-event idempotency (_sync_applied_events) prevents replay impact.
func VerifyRequest(req *http.Request, secret string, body []byte) error {
	if secret == "" {
		return nil
	}
	return VerifyRequestWithSecrets(req, []string{secret}, body)
}

// VerifyRequestWithSecrets validates HMAC-SHA256 authentication headers against one or more secrets
// (e.g., [cluster_secret, previous_cluster_secret]) to support zero-downtime rolling secret rotation
// across multi-tier clusters without interrupting live sync.
func VerifyRequestWithSecrets(req *http.Request, secrets []string, body []byte) error {
	var validSecrets []string
	for _, s := range secrets {
		if s != "" {
			validSecrets = append(validSecrets, s)
		}
	}
	if len(validSecrets) == 0 {
		return nil
	}
	if err := PreCheckAuthHeaders(req, validSecrets[0]); err != nil {
		return err
	}
	nodeID := req.Header.Get(HeaderNodeID)
	tsStr := req.Header.Get(HeaderTimestamp)
	sig := []byte(req.Header.Get(HeaderSignature))
	matched := false
	for _, sec := range validSecrets {
		expected := computeHMAC(sec, nodeID, tsStr, req.Method, req.URL.RequestURI(), body)
		if hmac.Equal([]byte(expected), sig) {
			matched = true
		}
	}
	if !matched {
		return fmt.Errorf("invalid HMAC signature from node %s", nodeID)
	}
	return nil
}

// VerifyPeerCertIdentity binds a verified mTLS client certificate's CN / DNS SAN / URI SAN
// to the request's X-TreeSync-Node header so a compromised node certificate cannot impersonate
// another node_id in the cluster hierarchy. Fails CLOSED when invoked without a verified client cert chain.
func VerifyPeerCertIdentity(req *http.Request) error {
	if req == nil || req.TLS == nil || len(req.TLS.VerifiedChains) == 0 || len(req.TLS.VerifiedChains[0]) == 0 {
		return fmt.Errorf("mTLS peer identity verification enabled but request has no verified client certificate")
	}
	nodeID := strings.TrimSpace(req.Header.Get(HeaderNodeID))
	if nodeID == "" || strings.Contains(nodeID, "/") {
		return fmt.Errorf("missing or invalid %s header for mTLS peer identity verification", HeaderNodeID)
	}
	leaf := req.TLS.VerifiedChains[0][0]
	if strings.EqualFold(strings.TrimSpace(leaf.Subject.CommonName), nodeID) {
		return nil
	}
	for _, dns := range leaf.DNSNames {
		if strings.EqualFold(strings.TrimSpace(dns), nodeID) {
			return nil
		}
	}
	for _, u := range leaf.URIs {
		if u == nil {
			continue
		}
		trimmedPath := strings.TrimRight(u.Path, "/")
		if trimmedPath == "" {
			if strings.EqualFold(u.Host, nodeID) {
				return nil
			}
		} else if strings.EqualFold(path.Base(trimmedPath), nodeID) {
			return nil
		}
	}
	return fmt.Errorf("mTLS peer certificate identity mismatch: header %s=%q does not match cert CN=%q or SANs",
		HeaderNodeID, nodeID, leaf.Subject.CommonName)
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

// GzipCompress compresses payload bytes using pooled gzip writers and buffers to minimize GC pressure.
func GzipCompress(data []byte) ([]byte, error) {
	buf := gzipBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		// Avoid retaining huge buffers permanently in the pool.
		if buf.Cap() <= 1024*1024 {
			buf.Reset()
			gzipBufPool.Put(buf)
		}
	}()

	gw := gzipWriterPool.Get().(*gzip.Writer)
	gw.Reset(buf)
	if _, err := gw.Write(data); err != nil {
		gw.Reset(io.Discard)
		gzipWriterPool.Put(gw)
		return nil, err
	}
	if err := gw.Close(); err != nil {
		gw.Reset(io.Discard)
		gzipWriterPool.Put(gw)
		return nil, err
	}
	gw.Reset(io.Discard)
	gzipWriterPool.Put(gw)

	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out, nil
}

// PayloadTooLargeError indicates an HTTP request or response body exceeded the configured max uncompressed byte limit.
type PayloadTooLargeError struct {
	MaxBytes int64
}

func (e *PayloadTooLargeError) Error() string {
	return fmt.Sprintf("payload exceeds max allowed size (%d bytes)", e.MaxBytes)
}

// ReadMaybeGzip transparently reads a possibly gzip-encoded HTTP request/response body,
// enforcing DefaultMaxBodyBytes to guard against GZIP bombs and OOM.
func ReadMaybeGzip(r io.Reader, contentEncoding string) ([]byte, error) {
	return ReadMaybeGzipLimited(r, contentEncoding, DefaultMaxBodyBytes)
}

// ReadMaybeGzipLimited reads a possibly gzip-encoded stream up to maxBytes (+1 sentinel to detect overflow)
// using pooled gzip readers to reduce high-concurrency allocations.
func ReadMaybeGzipLimited(r io.Reader, contentEncoding string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}
	var src io.Reader = r
	if contentEncoding == "gzip" {
		limRaw := io.LimitReader(r, maxBytes+1)
		var gr *gzip.Reader
		if pooled := gzipReaderPool.Get(); pooled != nil {
			gr = pooled.(*gzip.Reader)
			if err := gr.Reset(limRaw); err != nil {
				gzipReaderPool.Put(gr)
				return nil, err
			}
		} else {
			var err error
			gr, err = gzip.NewReader(limRaw)
			if err != nil {
				return nil, err
			}
		}
		defer func() {
			_ = gr.Close()
			gzipReaderPool.Put(gr)
		}()
		src = gr
	}
	limited := io.LimitReader(src, maxBytes+1)
	buf := gzipBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 1024*1024 {
			buf.Reset()
			gzipBufPool.Put(buf)
		}
	}()
	if _, err := io.Copy(buf, limited); err != nil {
		return nil, err
	}
	if int64(buf.Len()) > maxBytes {
		return nil, &PayloadTooLargeError{MaxBytes: maxBytes}
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out, nil
}
