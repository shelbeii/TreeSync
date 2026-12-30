package transport

import (
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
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
	readChunkPool  = sync.Pool{
		New: func() any {
			b := make([]byte, 64*1024)
			return &b
		},
	}
)

const (
	HeaderNodeID           = "X-TreeSync-Node"
	HeaderTimestamp        = "X-TreeSync-Timestamp"
	HeaderSignature        = "X-TreeSync-Signature"
	HeaderRequestID        = "X-TreeSync-Request-ID"
	HeaderRequestSignature = "X-TreeSync-Request-Signature"

	// DefaultMaxBodyBytes caps decoded HTTP/GZIP payloads (32MB) to prevent GZIP-bomb OOM attacks.
	DefaultMaxBodyBytes int64 = 32 * 1024 * 1024

	// DefaultMaxSkew preserves a wide ±24h clock-skew window for business sync (/push, /pull, /tunnel)
	// where offline field servers may drift before NTP sync and per-event _sync_applied_events protects idempotency.
	DefaultMaxSkew = 24 * time.Hour

	// DefaultAdminWriteMaxSkew enforces a tight ±5m request validity window for data-plane management writes
	// (paired with X-TreeSync-Request-ID replay/idempotency caching).
	DefaultAdminWriteMaxSkew = 5 * time.Minute
	MaxAdminWriteSkew        = time.Hour

	// MaxRequestIDLen bounds X-TreeSync-Request-ID header length to prevent memory abuse.
	MaxRequestIDLen = 128
)

// RequestExpiredError reports that a signed Data-Plane HTTP request timestamp falls outside the allowed skew window.
type RequestExpiredError struct {
	DeltaSec  int64
	MaxSkew   time.Duration
	AdminPath bool
}

func (e *RequestExpiredError) Error() string {
	scope := "clock-skew"
	if e.AdminPath {
		scope = "admin-write"
	}
	return fmt.Sprintf("request timestamp outside %s validity window (%s, delta=%ds)", scope, e.MaxSkew, e.DeltaSec)
}

// IsRequestExpiredError reports whether err is a RequestExpiredError.
func IsRequestExpiredError(err error) bool {
	var exp *RequestExpiredError
	return errors.As(err, &exp)
}

// AdminWriteMethods is the shared method policy for route registration and peer signing.
func AdminWriteMethods(path string) []string {
	path, _, _ = strings.Cut(path, "?")
	switch path {
	case "/api/v1/sync/schema/apply",
		"/api/v1/sync/schema/discover",
		"/api/v1/sync/snapshot/apply",
		OnlineSnapshotApplyPath,
		"/api/v1/sync/snapshot/bootstrap",
		"/api/v1/sync/gaps/resolve",
		"/api/v1/sync/conflicts/resolve",
		"/api/v1/sync/dlq/retry",
		"/api/v1/sync/dlq/dismiss",
		"/api/v1/sync/trigger",
		"/api/v1/sync/ownership/assign",
		"/api/v1/sync/config/apply",
		"/api/v1/sync/edge/repair",
		"/api/v1/sync/edge/checkpoint":
		return []string{http.MethodPost}
	case "/api/v1/sync/table/rows":
		return []string{http.MethodPost, http.MethodDelete}
	default:
		return nil
	}
}

func IsAdminWritePath(method, rawPath string) bool {
	for _, allowed := range AdminWriteMethods(rawPath) {
		if method == allowed {
			return true
		}
	}
	return false
}

// SignRequest retains the original HMAC on the wire so old receivers can still
// authenticate. Upgraded receivers require a second signature binding the request ID.
func SignRequest(req *http.Request, secret, nodeID string, body []byte) {
	SignRequestAt(req, secret, nodeID, body, time.Now())
}

// SignRequestAt signs req using an explicit timestamp (useful for deterministic expiry tests).
func SignRequestAt(req *http.Request, secret, nodeID string, body []byte, at time.Time) {
	if nodeID != "" {
		req.Header.Set(HeaderNodeID, nodeID)
	}
	if req.URL != nil && IsAdminWritePath(req.Method, req.URL.Path) && strings.TrimSpace(req.Header.Get(HeaderRequestID)) == "" {
		req.Header.Set(HeaderRequestID, uuid.NewString())
	}
	reqID := strings.TrimSpace(req.Header.Get(HeaderRequestID))
	if secret == "" && reqID == "" {
		return
	}
	ts := strconv.FormatInt(at.Unix(), 10)
	req.Header.Set(HeaderTimestamp, ts)
	if secret == "" {
		return
	}
	uri := req.URL.RequestURI()
	req.Header.Set(HeaderSignature, computeHMAC(secret, nodeID, ts, req.Method, uri, body))
	if reqID != "" {
		req.Header.Set(HeaderRequestSignature, computeHMACWithRequestID(secret, nodeID, ts, req.Method, uri, reqID, body))
	}
}

// PreCheckAuthHeaders performs a cheap header presence & timestamp check BEFORE decompressing
// HTTP/GZIP request bodies, preventing unauthenticated GZIP-decompression CPU/RAM exhaustion.
func PreCheckAuthHeaders(req *http.Request, secret string) error {
	return PreCheckAuthHeadersWithMaxSkew(req, secret, DefaultMaxSkew)
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// PreCheckAuthHeadersWithMaxSkew validates auth headers and enforces a custom clock-skew window.
func PreCheckAuthHeadersWithMaxSkew(req *http.Request, secret string, maxSkew time.Duration) error {
	if secret == "" {
		return nil
	}
	sig := strings.TrimSpace(req.Header.Get(HeaderSignature))
	if req.Header.Get(HeaderNodeID) == "" || req.Header.Get(HeaderTimestamp) == "" || sig == "" {
		return fmt.Errorf("missing TreeSync auth headers")
	}
	if !isHex64(sig) {
		return fmt.Errorf("invalid %s header format", HeaderSignature)
	}
	if reqSig := strings.TrimSpace(req.Header.Get(HeaderRequestSignature)); reqSig != "" && !isHex64(reqSig) {
		return fmt.Errorf("invalid %s header format", HeaderRequestSignature)
	}
	if reqID := strings.TrimSpace(req.Header.Get(HeaderRequestID)); len(reqID) > MaxRequestIDLen {
		return fmt.Errorf("invalid %s header: exceeds max length %d", HeaderRequestID, MaxRequestIDLen)
	}
	return CheckRequestTimestamp(req, maxSkew)
}

// CheckRequestTimestamp applies the request window after verifying an mTLS-only caller,
// and is also used during HMAC header validation.
func CheckRequestTimestamp(req *http.Request, maxSkew time.Duration) error {
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	ts, err := strconv.ParseInt(req.Header.Get(HeaderTimestamp), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid timestamp header")
	}
	delta := time.Now().Unix() - ts
	if math.Abs(float64(delta)) > maxSkew.Seconds() {
		adminPath := req.URL != nil && IsAdminWritePath(req.Method, req.URL.Path)
		return &RequestExpiredError{DeltaSec: delta, MaxSkew: maxSkew, AdminPath: adminPath}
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
	return VerifyRequestWithSecretsAndMaxSkew(req, secrets, body, DefaultMaxSkew)
}

// VerifyRequestWithSecretsAndMaxSkew validates HMAC-SHA256 headers against one or more secrets
// using an explicit timestamp validity window (e.g. DefaultAdminWriteMaxSkew for management writes).
func VerifyRequestWithSecretsAndMaxSkew(req *http.Request, secrets []string, body []byte, maxSkew time.Duration) error {
	var validSecrets []string
	for _, s := range secrets {
		if s != "" {
			validSecrets = append(validSecrets, s)
		}
	}
	if len(validSecrets) == 0 {
		return nil
	}
	if err := PreCheckAuthHeadersWithMaxSkew(req, validSecrets[0], maxSkew); err != nil {
		return err
	}
	nodeID := req.Header.Get(HeaderNodeID)
	tsStr := req.Header.Get(HeaderTimestamp)
	reqID := strings.TrimSpace(req.Header.Get(HeaderRequestID))
	sig := []byte(req.Header.Get(HeaderSignature))
	idSig := req.Header.Get(HeaderRequestSignature)
	if (reqID == "") != (idSig == "") {
		return fmt.Errorf("incomplete management request signature")
	}
	uri := req.URL.RequestURI()
	matched := false
	for _, sec := range validSecrets {
		expected := computeHMAC(sec, nodeID, tsStr, req.Method, uri, body)
		valid := hmac.Equal([]byte(expected), sig)
		if reqID != "" {
			expectedID := computeHMACWithRequestID(sec, nodeID, tsStr, req.Method, uri, reqID, body)
			validID := hmac.Equal([]byte(expectedID), []byte(idSig))
			valid = valid && validID
		}
		matched = matched || valid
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
	return computeHMACWithRequestID(secret, nodeID, ts, method, uri, "", body)
}

func computeHMACWithRequestID(secret, nodeID, ts, method, uri, reqID string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	if reqID != "" {
		mac.Write([]byte("TreeSync-Admin-Request-v1\x00"))
	}
	mac.Write([]byte(nodeID))
	mac.Write([]byte("|"))
	mac.Write([]byte(ts))
	mac.Write([]byte("|"))
	mac.Write([]byte(method))
	mac.Write([]byte("|"))
	mac.Write([]byte(uri))
	if reqID != "" {
		mac.Write([]byte("|req:"))
		mac.Write([]byte(reqID))
	}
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

	// When buf exceeds the 1MB pool cap, defer does not return it to gzipBufPool, so avoid doubling peak heap.
	if buf.Cap() > 1024*1024 {
		return buf.Bytes(), nil
	}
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

// Valid 20-byte empty gzip stream used to detach underlying reader references before pooling gzip.Reader.
var emptyGzipBytes = []byte{
	0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff,
	0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
}

// ReadMaybeGzipLimited reads a possibly gzip-encoded stream up to maxBytes (+1 sentinel to detect overflow)
// using pooled gzip readers to reduce high-concurrency allocations.
func ReadMaybeGzipLimited(r io.Reader, contentEncoding string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}
	var (
		src    io.Reader = r
		limRaw *io.LimitedReader
		gr     *gzip.Reader
	)
	if strings.EqualFold(strings.TrimSpace(contentEncoding), "gzip") {
		// Allow modest gzip header/framing slack over maxBytes for incompressible payloads near the limit.
		rawLimit := maxBytes + 64*1024 + 1
		limRaw = &io.LimitedReader{R: r, N: rawLimit}
		if pooled := gzipReaderPool.Get(); pooled != nil {
			gr = pooled.(*gzip.Reader)
			if err := gr.Reset(limRaw); err != nil {
				// Do not return an error-tainted reader to the pool.
				return nil, err
			}
		} else {
			var err error
			gr, err = gzip.NewReader(limRaw)
			if err != nil {
				return nil, err
			}
		}
		src = gr
	}
	// Read in bounded 64 KiB chunks and cap slice capacity strictly at maxBytes+1 so a payload near
	// maxBytes never triggers bytes.Buffer 2x doubling (e.g. 32 MiB -> 64 MiB temporary spike).
	limited := io.LimitReader(src, maxBytes+1)
	var out []byte
	var copyErr error
	const chunkSize = 64 * 1024
	if maxBytes <= 1024*1024 {
		buf := gzipBufPool.Get().(*bytes.Buffer)
		buf.Reset()
		_, copyErr = io.Copy(buf, limited)
		if copyErr == nil && int64(buf.Len()) <= maxBytes {
			out = make([]byte, buf.Len())
			copy(out, buf.Bytes())
		}
		exceeded := int64(buf.Len()) > maxBytes
		if buf.Cap() <= 1024*1024 {
			buf.Reset()
			gzipBufPool.Put(buf)
		}
		if gr != nil {
			closeErr := gr.Close()
			if copyErr == nil && closeErr == nil && !exceeded {
				_ = gr.Reset(bytes.NewReader(emptyGzipBytes))
				gzipReaderPool.Put(gr)
			} else if copyErr == nil && closeErr != nil && !exceeded {
				copyErr = closeErr
			}
		}
		if copyErr != nil {
			if limRaw != nil && limRaw.N == 0 && (errors.Is(copyErr, io.ErrUnexpectedEOF) || errors.Is(copyErr, io.EOF)) {
				return nil, &PayloadTooLargeError{MaxBytes: maxBytes}
			}
			return nil, copyErr
		}
		if exceeded {
			return nil, &PayloadTooLargeError{MaxBytes: maxBytes}
		}
		return out, nil
	}

	tmpPtr := readChunkPool.Get().(*[]byte)
	tmp := *tmpPtr
	defer readChunkPool.Put(tmpPtr)
	for {
		n, rErr := limited.Read(tmp)
		if n > 0 {
			if int64(len(out))+int64(n) > maxBytes {
				out = nil
				copyErr = &PayloadTooLargeError{MaxBytes: maxBytes}
				break
			}
			// Grow cleanly without doubling past maxBytes
			need := len(out) + n
			if need > cap(out) {
				nextCap := cap(out) * 2
				if nextCap < 8192 {
					nextCap = 8192
				}
				if nextCap < need {
					nextCap = need
				}
				if int64(nextCap) > maxBytes {
					nextCap = int(maxBytes)
				}
				grown := make([]byte, len(out), nextCap)
				copy(grown, out)
				out = grown
			}
			out = append(out, tmp[:n]...)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			copyErr = rErr
			break
		}
	}
	if gr != nil {
		closeErr := gr.Close()
		if copyErr == nil && closeErr == nil && int64(len(out)) <= maxBytes {
			_ = gr.Reset(bytes.NewReader(emptyGzipBytes))
			gzipReaderPool.Put(gr)
		} else if copyErr == nil && closeErr != nil && int64(len(out)) <= maxBytes {
			copyErr = closeErr
		}
	}
	if copyErr != nil {
		if limRaw != nil && limRaw.N == 0 && (errors.Is(copyErr, io.ErrUnexpectedEOF) || errors.Is(copyErr, io.EOF)) {
			return nil, &PayloadTooLargeError{MaxBytes: maxBytes}
		}
		return nil, copyErr
	}
	if int64(len(out)) > maxBytes {
		return nil, &PayloadTooLargeError{MaxBytes: maxBytes}
	}
	return out, nil
}
