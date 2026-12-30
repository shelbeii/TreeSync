package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/transport"
)

const (
	maxAdminCachedResponseSize = 2 * 1024 * 1024
	adminRequestPendingTTL     = 24 * time.Hour
	// Retain receipts for the entire acceptance window even if the skew setting increases.
	adminRequestReceiptTTL = 2*transport.MaxAdminWriteSkew + time.Minute
)

type verifiedBodyCtxKey struct{}

func withVerifiedBody(ctx context.Context, body []byte) context.Context {
	return context.WithValue(ctx, verifiedBodyCtxKey{}, body)
}

func verifiedBodyFromContext(ctx context.Context) ([]byte, bool) {
	body, ok := ctx.Value(verifiedBodyCtxKey{}).([]byte)
	return body, ok
}

type adminRequestReceipt struct {
	Fingerprint     [32]byte `json:"fingerprint"`
	PendingToken    string   `json:"pending_token,omitempty"`
	Status          int      `json:"status,omitempty"`
	ContentType     string   `json:"content_type,omitempty"`
	ContentEncoding string   `json:"content_encoding,omitempty"`
	ErrorCode       string   `json:"error_code,omitempty"`
	Body            []byte   `json:"body,omitempty"`
	TooLarge        bool     `json:"too_large,omitempty"`
}

// Hold ordinary responses until the receipt is durable. Stream oversized responses
// without buffering them in memory. The receipt then records that a repeat cannot be served.
type adminResponseWriter struct {
	w        http.ResponseWriter
	status   int
	buf      bytes.Buffer
	streamed bool
}

func (r *adminResponseWriter) Header() http.Header { return r.w.Header() }

func (r *adminResponseWriter) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}

func (r *adminResponseWriter) Write(p []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	if r.streamed {
		return r.w.Write(p)
	}
	if len(p) <= maxAdminCachedResponseSize-r.buf.Len() {
		return r.buf.Write(p)
	}
	r.streamed = true
	r.w.WriteHeader(r.status)
	_, err := r.w.Write(r.buf.Bytes())
	r.buf = bytes.Buffer{}
	if err != nil {
		return 0, err
	}
	return r.w.Write(p)
}

func (a *NodeAgent) adminWriteMaxSkew() time.Duration {
	if ov := a.adminWriteMaxSkewOverride.Load(); ov > 0 {
		return min(time.Duration(ov), transport.MaxAdminWriteSkew)
	}
	sec := a.Tuning().AdminWriteMaxSkewSec
	if sec <= 0 {
		return transport.DefaultAdminWriteMaxSkew
	}
	return min(time.Duration(sec)*time.Second, transport.MaxAdminWriteSkew)
}

// SetAdminWriteMaxSkew overrides the management request validity window in tests.
// Pass <= 0 to restore tuning/default.
func (a *NodeAgent) SetAdminWriteMaxSkew(d time.Duration) {
	a.adminWriteMaxSkewOverride.Store(int64(d))
}

func (a *NodeAgent) maxSkewForRequest(r *http.Request) time.Duration {
	if transport.IsAdminWritePath(r.Method, r.URL.Path) {
		return a.adminWriteMaxSkew()
	}
	return transport.DefaultMaxSkew
}

func adminRequestError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("X-TreeSync-Error", code)
	http.Error(w, message, status)
}

func (a *NodeAgent) guardAdminWriteReplay(next http.HandlerFunc) http.HandlerFunc {
	// The router binds the exact methods accepted by transport.AdminWriteMethods.
	return func(w http.ResponseWriter, r *http.Request) {
		body, ok := a.readVerifiedBody(w, r)
		if !ok {
			return
		}
		ctx := withVerifiedBody(r.Context(), body)
		reqID := strings.TrimSpace(r.Header.Get(transport.HeaderRequestID))
		protocol := "request-id"
		if reqID == "" {
			secrets, requirePeerIdentity := a.authPolicy()
			signed := false
			for _, sec := range secrets {
				if sec != "" {
					signed = true
					break
				}
			}
			if !signed && !requirePeerIdentity {
				// Explicitly insecure local/demo mode has no authenticated sender.
				next(w, r.WithContext(ctx))
				return
			}
			if !signed || !a.Tuning().AdminWriteAllowLegacy {
				adminRequestError(w, http.StatusBadRequest, "MISSING_REQUEST_ID",
					"management write requires a signed X-TreeSync-Request-ID")
				return
			}
			// A legacy client has no logical operation ID. Deduplicate the same signed
			// request during the explicitly enabled rolling-upgrade window.
			protocol = "legacy-signature"
			reqID = r.Header.Get(transport.HeaderSignature)
		}
		if len(reqID) > transport.MaxRequestIDLen {
			adminRequestError(w, http.StatusBadRequest, "INVALID_REQUEST_ID", "management request ID is too long")
			return
		}
		// A trigger refused at admission has no operation to record. Leave its
		// request ID available for a retry once capture is healthy again.
		if r.URL.Path == "/api/v1/sync/trigger" {
			if _, err := a.captureReadiness(ctx); writeCaptureUnavailable(w, err) {
				return
			}
		}

		store := a.adminRequestStore
		if store == nil {
			adminRequestError(w, http.StatusServiceUnavailable, "REQUEST_STORE_UNAVAILABLE", "management request store unavailable")
			return
		}
		caller := r.Header.Get(transport.HeaderNodeID)
		identity, _ := json.Marshal([]string{a.Engine.NodeID(), caller, r.Method, r.URL.Path, protocol, reqID})
		keyHash := sha256.Sum256(identity)
		key := storage.AdminRequestKeyPrefix + hex.EncodeToString(keyHash[:])
		h := sha256.New()
		h.Write([]byte(r.URL.RawQuery))
		h.Write([]byte{0})
		h.Write(body)
		receipt := adminRequestReceipt{PendingToken: uuid.NewString()}
		copy(receipt.Fingerprint[:], h.Sum(nil))
		pending, _ := json.Marshal(receipt)
		claimed, existing, err := store.Claim(ctx, key, pending, adminRequestPendingTTL)
		if err != nil {
			log.Printf("[TreeSync] node=%s could not reserve management request: %v", a.Engine.NodeID(), err)
			adminRequestError(w, http.StatusServiceUnavailable, "REQUEST_STORE_UNAVAILABLE", "could not reserve management request")
			return
		}
		if !claimed {
			replayAdminReceipt(w, r, existing, receipt.Fingerprint)
			return
		}

		response := &adminResponseWriter{w: w}
		next(response, r.WithContext(ctx))
		response.WriteHeader(http.StatusOK)
		receipt.PendingToken = ""
		receipt.Status = response.status
		receipt.ContentType = w.Header().Get("Content-Type")
		receipt.ContentEncoding = w.Header().Get("Content-Encoding")
		receipt.ErrorCode = w.Header().Get("X-TreeSync-Error")
		receipt.Body = response.buf.Bytes()
		receipt.TooLarge = response.streamed
		final, _ := json.Marshal(receipt)

		// The caller may have disconnected after a durable side effect. Keep its original
		// leader fence and make a bounded attempt to store the response anyway.
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := store.Finish(saveCtx, key, pending, final, adminRequestReceiptTTL); err != nil {
			log.Printf("[TreeSync] node=%s could not confirm management request outcome: %v", a.Engine.NodeID(), err)
			if !response.streamed {
				w.Header().Del("Content-Length")
				w.Header().Del("Content-Type")
				w.Header().Del("Content-Encoding")
				w.Header().Del("Vary")
				adminRequestError(w, http.StatusServiceUnavailable, "REQUEST_OUTCOME_UNKNOWN",
					"management request outcome could not be recorded; verify the result before starting a new operation")
			}
			return
		}
		if !response.streamed {
			w.WriteHeader(response.status)
			_, _ = w.Write(response.buf.Bytes())
		}
	}
}

func replayAdminReceipt(w http.ResponseWriter, r *http.Request, raw []byte, fingerprint [32]byte) {
	var receipt adminRequestReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		adminRequestError(w, http.StatusServiceUnavailable, "REQUEST_STORE_UNAVAILABLE", "management receipt is unreadable")
		return
	}
	switch {
	case receipt.Fingerprint != fingerprint:
		adminRequestError(w, http.StatusConflict, "REQUEST_ID_CONFLICT", "request ID already used with a different payload")
	case receipt.PendingToken != "":
		adminRequestError(w, http.StatusConflict, "REQUEST_IN_FLIGHT",
			"management request is in progress or its outcome is unknown; verify the result before retrying with a new ID")
	case receipt.TooLarge || receipt.Status < 200 || receipt.Status > 599:
		adminRequestError(w, http.StatusConflict, "REQUEST_RESULT_UNAVAILABLE", "management request response is unavailable")
	default:
		body := receipt.Body
		encoding := strings.TrimSpace(receipt.ContentEncoding)
		if strings.EqualFold(encoding, "gzip") && !strings.Contains(strings.ToLower(r.Header.Get("Accept-Encoding")), "gzip") {
			gr, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				adminRequestError(w, http.StatusConflict, "REQUEST_RESULT_UNAVAILABLE", "cached compressed management response could not be decoded")
				return
			}
			maxPlain := int64(maxAdminCachedResponseSize * 4)
			plain, rErr := io.ReadAll(io.LimitReader(gr, maxPlain+1))
			closeErr := gr.Close()
			if rErr != nil || closeErr != nil || int64(len(plain)) > maxPlain {
				adminRequestError(w, http.StatusConflict, "REQUEST_RESULT_UNAVAILABLE", "cached compressed management response exceeds plain replay limit")
				return
			}
			body = plain
			encoding = ""
		}
		if receipt.ContentType != "" {
			w.Header().Set("Content-Type", receipt.ContentType)
		}
		if encoding != "" {
			w.Header().Set("Content-Encoding", encoding)
			w.Header().Set("Vary", "Accept-Encoding")
		}
		if receipt.ErrorCode != "" {
			w.Header().Set("X-TreeSync-Error", receipt.ErrorCode)
		}
		w.Header().Set("X-TreeSync-Idempotent-Replay", "true")
		w.WriteHeader(receipt.Status)
		_, _ = w.Write(body)
	}
}
