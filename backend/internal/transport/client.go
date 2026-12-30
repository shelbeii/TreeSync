package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// DialContextFunc matches http.Transport.DialContext for pluggable custom transports (mTLS, proxy, relay, etc.).
type DialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// DialerFactory builds a custom DialContextFunc for a given (local, target) node pair.
type DialerFactory func(local, target *topology.Node) (DialContextFunc, error)

var (
	dialerRegMu sync.RWMutex
	dialerReg   = map[topology.TransportMode]DialerFactory{}
)

// RegisterDialer registers a custom transport dialer plugin for a TransportMode.
func RegisterDialer(mode topology.TransportMode, factory DialerFactory) {
	if mode == "" || factory == nil {
		return
	}
	dialerRegMu.Lock()
	defer dialerRegMu.Unlock()
	dialerReg[mode] = factory
}

// SupportedCustomDialers returns the sorted list of registered custom transport dialer modes.
func SupportedCustomDialers() []topology.TransportMode {
	dialerRegMu.RLock()
	defer dialerRegMu.RUnlock()
	out := make([]topology.TransportMode, 0, len(dialerReg))
	for k := range dialerReg {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func lookupCustomDialer(mode topology.TransportMode) (DialerFactory, bool) {
	dialerRegMu.RLock()
	defer dialerRegMu.RUnlock()
	fn, ok := dialerReg[mode]
	return fn, ok
}

// PeerClient handles authenticated, compressed HTTP communication between TreeSync nodes,
// supporting direct connections, SSH bastion tunnels, custom registered dialers, TLS/mTLS,
// and strict asymmetric firewall enforcement.
type PeerClient struct {
	localNodeID         string
	secret              string
	enforceFirewall     bool
	maxBodyBytes        atomic.Int64
	maxTransientRetries atomic.Int32
	retryBaseDelay      atomic.Int64
	tlsConfig           *tls.Config
	directClient        atomic.Pointer[http.Client]
	graphProvider       atomic.Pointer[func() *topology.GraphTopology]

	bastionMu      sync.Mutex
	closed         bool
	tlsEpoch       uint64
	bastionClients map[string]*http.Client
	bastionDialers map[string]*BastionDialer
	customClients  map[string]*http.Client
}

func disallowRedirects(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

// NewPeerClient constructs a production-tuned PeerClient with high-concurrency HTTP keepalive pooling.
func NewPeerClient(localNodeID, secret string, enforceFirewall bool) *PeerClient {
	c := &PeerClient{
		localNodeID:     localNodeID,
		secret:          secret,
		enforceFirewall: enforceFirewall,
		bastionClients:  make(map[string]*http.Client),
		bastionDialers:  make(map[string]*BastionDialer),
		customClients:   make(map[string]*http.Client),
	}
	c.maxBodyBytes.Store(DefaultMaxBodyBytes)
	c.maxTransientRetries.Store(2)
	c.retryBaseDelay.Store(int64(100 * time.Millisecond))
	c.directClient.Store(&http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: disallowRedirects,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   4 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   8 * time.Second,
			ResponseHeaderTimeout: 0, // Bounded by http.Client.Timeout for normal calls and caller ctx for long-running ops
			ForceAttemptHTTP2:     true,
		},
	})
	return c
}

// SetTLSConfig configures custom TLS/mTLS client certificates for peer communication.
func (c *PeerClient) SetTLSConfig(cfg *tls.Config) {
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	c.tlsEpoch++
	if cfg != nil {
		c.tlsConfig = cfg.Clone()
	} else {
		c.tlsConfig = nil
	}
	if cur := c.directClient.Load(); cur != nil {
		if tr, ok := cur.Transport.(*http.Transport); ok {
			tr2 := tr.Clone()
			if c.tlsConfig != nil {
				tr2.TLSClientConfig = c.tlsConfig.Clone()
			} else {
				tr2.TLSClientConfig = nil
			}
			c.directClient.Store(&http.Client{
				Timeout:       cur.Timeout,
				CheckRedirect: disallowRedirects,
				Transport:     tr2,
			})
			cur.CloseIdleConnections()
		}
	}
	// Reset cached bastion/custom HTTP clients & close old SSH dialers so they pick up the new TLS config cleanly without leaking sockets.
	for _, d := range c.bastionDialers {
		_ = d.Close()
	}
	for _, hc := range c.bastionClients {
		hc.CloseIdleConnections()
	}
	for _, hc := range c.customClients {
		hc.CloseIdleConnections()
	}
	c.bastionDialers = make(map[string]*BastionDialer)
	c.bastionClients = make(map[string]*http.Client)
	c.customClients = make(map[string]*http.Client)
}

func bastionCacheKey(prefix string, bastionCfg topology.BastionConfig) string {
	credHash := sha256.Sum256([]byte(bastionCfg.Password + "|" + bastionCfg.PrivateKeyPEM + "|" + bastionCfg.PrivateKeyPath + "|" + bastionCfg.KnownHostsPath + "|" + bastionCfg.HostKeyFingerprint))
	return fmt.Sprintf("%s%s:%d:%s:%s", prefix, bastionCfg.Host, bastionCfg.Port, bastionCfg.Username, hex.EncodeToString(credHash[:8]))
}

// PruneCachedClients closes and clears all cached SSH bastion and custom HTTP clients.
func (c *PeerClient) PruneCachedClients() {
	c.PruneForConfig(nil)
}

// PruneForConfig closes and removes ONLY cached SSH bastion dialers and custom HTTP clients
// that are no longer referenced by any active edge/node in cfg, keeping active tunnels warm
// and preventing mid-flight net.ErrClosed errors during periodic reconciliation or unrelated reloads.
func (c *PeerClient) PruneForConfig(cfg *model.ClusterConfig) {
	c.bastionMu.Lock()
	if len(c.bastionDialers) == 0 && len(c.bastionClients) == 0 && len(c.customClients) == 0 {
		c.bastionMu.Unlock()
		return
	}
	c.bastionMu.Unlock()

	keepBastion := make(map[string]bool)
	keepCustom := make(map[string]bool)
	if cfg != nil {
		if cfg.IsGraphMode() && cfg.Graph != nil {
			for _, e := range cfg.Graph.Edges {
				if e == nil || !e.Enabled {
					continue
				}
				if e.TransportMode == topology.TransportSSHBastion && e.Bastion.Enabled {
					keepBastion[bastionCacheKey("edge:", e.Bastion)] = true
				} else if e.TransportMode != "" {
					keepCustom[string(e.TransportMode)+":edge:"+e.ID] = true
				}
			}
		} else if cfg.Topology != nil {
			for _, n := range cfg.Topology.Nodes {
				if n != nil && n.Online && n.TransportMode == topology.TransportSSHBastion && n.Bastion.Enabled {
					keepBastion[bastionCacheKey("", n.Bastion)] = true
				}
			}
			if ln := cfg.Topology.Nodes[c.localNodeID]; ln != nil && ln.TransportMode != "" {
				for _, t := range cfg.Topology.Nodes {
					if t != nil && t.Online {
						keepCustom[string(ln.TransportMode)+":"+t.ID] = true
					}
				}
			}
		}
	}

	var staleDialers []*BastionDialer
	var staleClients []*http.Client

	c.bastionMu.Lock()
	for k, d := range c.bastionDialers {
		if !keepBastion[k] {
			staleDialers = append(staleDialers, d)
			delete(c.bastionDialers, k)
		}
	}
	for k, hc := range c.bastionClients {
		if !keepBastion[k] {
			staleClients = append(staleClients, hc)
			delete(c.bastionClients, k)
		}
	}
	for k, hc := range c.customClients {
		if !keepCustom[k] {
			staleClients = append(staleClients, hc)
			delete(c.customClients, k)
		}
	}
	c.bastionMu.Unlock()

	for _, d := range staleDialers {
		_ = d.Close()
	}
	for _, hc := range staleClients {
		hc.CloseIdleConnections()
	}
}

func (c *PeerClient) getDirectClient() *http.Client {
	return c.directClient.Load()
}

func longOpHTTPClient(hc *http.Client) *http.Client {
	if hc == nil {
		return nil
	}
	cp := *hc
	cp.Timeout = 0 // Rely on caller ctx deadline for long-running audit/repair/snapshot operations
	return &cp
}

func (c *PeerClient) getTLSConfigClone() *tls.Config {
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	if c.tlsConfig == nil {
		return nil
	}
	return c.tlsConfig.Clone()
}

// SetMaxBodyBytes overrides the maximum allowed HTTP response body size (bytes).
func (c *PeerClient) SetMaxBodyBytes(n int64) {
	if n > 0 {
		c.maxBodyBytes.Store(n)
	}
}

// MaxBodyBytes returns the configured maximum allowed HTTP body size in bytes.
func (c *PeerClient) MaxBodyBytes() int64 {
	if n := c.maxBodyBytes.Load(); n > 0 {
		return n
	}
	return DefaultMaxBodyBytes
}

// SetRetryPolicy configures fast automatic retries for transient network drops and HTTP 502/503/504 responses.
func (c *PeerClient) SetRetryPolicy(maxRetries int, baseDelay time.Duration) {
	if maxRetries >= 0 {
		c.maxTransientRetries.Store(int32(maxRetries))
	}
	if baseDelay > 0 {
		c.retryBaseDelay.Store(int64(baseDelay))
	}
}

// PeerHTTPError represents a non-2xx HTTP response returned by a remote TreeSync peer.
type PeerHTTPError struct {
	PeerID           string
	StatusCode       int
	ErrorCode        string
	Body             string
	MaxBodyBytesHint int64
	OversizedEvent   *OversizedEventError
}

const LocalCaptureBacklogCode = "LOCAL_CAPTURE_BACKLOG"
const SidecarCapacityCode = "SIDECAR_CAPACITY"

const CaptureUnavailableCode = "CDC_UNAVAILABLE"

func IsCaptureUnavailableResponse(err error) bool {
	var response *PeerHTTPError
	return errors.As(err, &response) && response.StatusCode == http.StatusServiceUnavailable && response.ErrorCode == CaptureUnavailableCode
}

func (e *PeerHTTPError) Error() string {
	return fmt.Sprintf("peer %s returned HTTP %d: %s", e.PeerID, e.StatusCode, e.Body)
}

// IsConfigStaleError reports whether err indicates the receiver rejected events because its active
// cluster_config version lags behind an event's ConfigVersion (HTTP 409 CONFIG_STALE or model.ConfigStaleError).
func IsConfigStaleError(err error) bool {
	if err == nil {
		return false
	}
	var staleErr *model.ConfigStaleError
	if errors.As(err, &staleErr) {
		return true
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
		return httpErr.ErrorCode == "CONFIG_STALE" || strings.Contains(strings.ToLower(httpErr.Body), "config stale")
	}
	return false
}

// IsConfigConflictError reports whether err indicates the receiver rejected a same-version
// ClusterConfig whose content digest conflicts with the already-active config on that node.
func IsConfigConflictError(err error) bool {
	if err == nil {
		return false
	}
	var conflictErr *model.ConfigConflictError
	if errors.As(err, &conflictErr) {
		return true
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
		return strings.Contains(strings.ToLower(httpErr.Body), "config conflict")
	}
	return false
}

// PolicyBlockedError indicates the local node is prevented by asymmetric network firewall
// or SSH bastion policy from initiating a direct outbound dial to the target node.
// This represents a deliberate network-policy boundary rather than a target-node outage.
type PolicyBlockedError struct {
	FromNodeID     string
	ToNodeID       string
	RequireBastion bool
	Reason         string
}

func (e *PolicyBlockedError) Error() string {
	if e == nil {
		return "network policy blocked dial"
	}
	if e.RequireBastion {
		return fmt.Sprintf("firewall requires SSH bastion tunnel for %s -> %s (%s)", e.FromNodeID, e.ToNodeID, e.Reason)
	}
	return fmt.Sprintf("firewall denied dial %s -> %s: %s", e.FromNodeID, e.ToNodeID, e.Reason)
}

// IsPolicyBlockedError reports whether err was returned because asymmetric network policy
// prohibits the local node from dialing the target node directly.
func IsPolicyBlockedError(err error) (*PolicyBlockedError, bool) {
	if err == nil {
		return nil, false
	}
	var pbe *PolicyBlockedError
	if errors.As(err, &pbe) && pbe != nil {
		return pbe, true
	}
	return nil, false
}

// IsAuthOrConfigError reports whether err represents a caller cancellation, a network-policy
// boundary rejection, an auth/config rejection or a management request receipt conflict,
// or a payload-size limit error (HTTP 413) that should NOT trip a remote peer's availability
// circuit breaker or trigger failover.
func IsAuthOrConfigError(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := IsPolicyBlockedError(err); ok {
		return true
	}
	if errors.Is(err, context.Canceled) || IsConfigStaleError(err) || IsConfigConflictError(err) || IsPayloadTooLargeError(err) || IsRequestExpiredError(err) {
		return true
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
			http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge:
			return true
		case http.StatusConflict:
			switch httpErr.ErrorCode {
			case "REQUEST_ID_CONFLICT", "REQUEST_IN_FLIGHT", "REQUEST_RESULT_UNAVAILABLE":
				return true
			}
			lower := strings.ToLower(httpErr.Body)
			if strings.Contains(lower, "request_id") || strings.Contains(lower, "request id") || strings.Contains(lower, "in progress") {
				return true
			}
		}
	}
	return false
}

func isRetryablePeerHTTPError(httpErr *PeerHTTPError) bool {
	if httpErr == nil {
		return false
	}
	// Do NOT amplify structured TreeSync backpressure / terminal errors (which are handled by outer sync loops
	// or must preserve exact error semantics such as REQUEST_OUTCOME_UNKNOWN).
	switch strings.TrimSpace(httpErr.ErrorCode) {
	case "SIDECAR_CAPACITY", "LOCAL_CAPTURE_BACKLOG", "CDC_UNAVAILABLE", "SNAPSHOT_BUSY",
		"REQUEST_OUTCOME_UNKNOWN", "REQUEST_STORE_UNAVAILABLE":
		return false
	}
	code := httpErr.StatusCode
	return code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout ||
		code == http.StatusTooManyRequests
}

func isTransientTransportErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	// NEVER retry TCP dial failures (unreachable/stopped host, connection refused, dial i/o timeout):
	// retrying dead-host dials stalls failover detection 3x; let PeerCircuitBreaker handle peer-down backoff!
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "dial tcp") {
		return false
	}
	for _, kw := range []string{
		"connection reset by peer",
		"broken pipe",
		"wsarecv",
		"wsasend",
		"use of closed network connection",
		"unexpected eof",
		"http2: client connection lost",
		"server closed idle connection",
	} {
		if strings.Contains(msg, kw) {
			return true
		}
	}
	return false
}

// Close releases any cached SSH bastion connections and idle HTTP transports.
func (c *PeerClient) Close() {
	if dc := c.directClient.Load(); dc != nil {
		dc.CloseIdleConnections()
	}
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	c.closed = true
	for _, d := range c.bastionDialers {
		_ = d.Close()
	}
	for _, hc := range c.bastionClients {
		hc.CloseIdleConnections()
	}
	for _, hc := range c.customClients {
		hc.CloseIdleConnections()
	}
	c.bastionDialers = map[string]*BastionDialer{}
	c.bastionClients = map[string]*http.Client{}
	c.customClients = map[string]*http.Client{}
}

// SetGraphProvider registers a live GraphTopology supplier so legacy PeerClient calls
// (passing topo == nil in Graph mode) automatically enforce ZonePolicies and reuse edge SSH Bastions.
func (c *PeerClient) SetGraphProvider(fn func() *topology.GraphTopology) {
	if fn == nil {
		c.graphProvider.Store(nil)
		return
	}
	c.graphProvider.Store(&fn)
}

func (c *PeerClient) activeGraph() *topology.GraphTopology {
	if fp := c.graphProvider.Load(); fp != nil && *fp != nil {
		return (*fp)()
	}
	return nil
}

func (c *PeerClient) clientFor(topo *topology.Topology, target *topology.Node, localNode *topology.Node) (*http.Client, error) {
	if target == nil {
		return nil, fmt.Errorf("target node is nil")
	}
	if !target.Online {
		return nil, fmt.Errorf("target node %s is offline", target.ID)
	}
	if topo == nil {
		if g := c.activeGraph(); g != nil {
			gTarget, ok := g.GetNode(target.ID)
			if !ok || gTarget == nil {
				return nil, fmt.Errorf("target graph node %s not found in active topology", target.ID)
			}
			var gLocal *topology.GraphNode
			if localNode != nil {
				gLocal, _ = g.GetNode(localNode.ID)
			}
			return c.clientForGraph(g, nil, gTarget, gLocal)
		}
		if c.enforceFirewall {
			return nil, &PolicyBlockedError{
				FromNodeID: c.localNodeID,
				ToNodeID:   target.ID,
				Reason:     "firewall policy enforced but neither tree nor graph topology is active",
			}
		}
	}

	useBastion := false
	var bastionCfg topology.BastionConfig

	if localNode != nil && localNode.TransportMode == topology.TransportSSHBastion && localNode.Bastion.Enabled && localNode.ParentID == target.ID {
		useBastion = true
		bastionCfg = localNode.Bastion
	}

	if c.enforceFirewall && topo != nil {
		dec := topo.CheckAsymmetricNetworkPolicy(c.localNodeID, target.ID)
		if !dec.Allowed {
			return nil, &PolicyBlockedError{
				FromNodeID: c.localNodeID,
				ToNodeID:   target.ID,
				Reason:     dec.Reason,
			}
		}
		if dec.RequireBastion && !useBastion {
			return nil, &PolicyBlockedError{
				FromNodeID:     c.localNodeID,
				ToNodeID:       target.ID,
				RequireBastion: true,
				Reason:         dec.Reason,
			}
		}
	}

	if !useBastion {
		// Check pluggable custom dialer registry for custom TransportModes (e.g. mTLS/proxy/gRPC relay).
		if localNode != nil {
			if factory, ok := lookupCustomDialer(localNode.TransportMode); ok {
				cKey := string(localNode.TransportMode) + ":" + target.ID
				c.bastionMu.Lock()
				if c.closed {
					c.bastionMu.Unlock()
					return nil, net.ErrClosed
				}
				if hc, exists := c.customClients[cKey]; exists {
					c.bastionMu.Unlock()
					return hc, nil
				}
				epoch := c.tlsEpoch
				var tlsClone *tls.Config
				if c.tlsConfig != nil {
					tlsClone = c.tlsConfig.Clone()
				}
				c.bastionMu.Unlock()
				dialFn, err := factory(localNode, target)
				if err != nil {
					return nil, fmt.Errorf("custom dialer %s for %s: %w", localNode.TransportMode, target.ID, err)
				}
				hc := &http.Client{
					Timeout:       20 * time.Second,
					CheckRedirect: disallowRedirects,
					Transport: &http.Transport{
						DialContext:           dialFn,
						TLSClientConfig:       tlsClone,
						MaxIdleConns:          64,
						MaxIdleConnsPerHost:   16,
						IdleConnTimeout:       90 * time.Second,
						TLSHandshakeTimeout:   8 * time.Second,
						ResponseHeaderTimeout: 0, // Long-running audits/snapshots bound by caller ctx deadline
					},
				}
				c.bastionMu.Lock()
				if c.closed {
					c.bastionMu.Unlock()
					hc.CloseIdleConnections()
					return nil, net.ErrClosed
				}
				if c.tlsEpoch != epoch {
					c.bastionMu.Unlock()
					return hc, nil
				}
				if existing, exists := c.customClients[cKey]; exists {
					c.bastionMu.Unlock()
					hc.CloseIdleConnections()
					return existing, nil
				}
				c.customClients[cKey] = hc
				c.bastionMu.Unlock()
				return hc, nil
			}
		}
		return c.getDirectClient(), nil
	}

	key := bastionCacheKey("", bastionCfg)
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	if c.closed {
		return nil, net.ErrClosed
	}
	if hc, ok := c.bastionClients[key]; ok {
		return hc, nil
	}
	var tlsClone *tls.Config
	if c.tlsConfig != nil {
		tlsClone = c.tlsConfig.Clone()
	}
	dialer := NewBastionDialer(bastionCfg)
	hc := &http.Client{
		Timeout:       20 * time.Second,
		CheckRedirect: disallowRedirects,
		Transport: &http.Transport{
			DialContext:           dialer.DialContext,
			TLSClientConfig:       tlsClone,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   8 * time.Second,
			ResponseHeaderTimeout: 0, // Long-running audits/snapshots bound by caller ctx deadline
		},
	}
	c.bastionDialers[key] = dialer
	c.bastionClients[key] = hc
	return hc, nil
}

func isIdempotentRequest(method, path string) bool {
	p, query, _ := strings.Cut(path, "?")
	if method == http.MethodGet || method == http.MethodHead {
		// Opening an online snapshot (GET /api/v1/sync/snapshot without snapshot_id/snapshot_hlc)
		// allocates a stateful server session and pins a Repeatable-Read transaction (max 2 slots).
		// Retrying a failed page-1 open leaks sessions and exhausts slots for 3 minutes!
		if p == "/api/v1/sync/snapshot" &&
			!strings.Contains(query, "snapshot_id=") &&
			!strings.Contains(query, "snapshot_hlc=") {
			return false
		}
		return true
	}
	switch p {
	case "/api/v1/sync/push",
		"/api/v1/sync/config/apply",
		"/api/v1/sync/audit/buckets",
		"/api/v1/sync/schema/apply",
		OnlineSnapshotApplyPath,
		"/api/v1/sync/snapshot/apply":
		return true
	default:
		return false
	}
}

func (c *PeerClient) doJSON(ctx context.Context, topo *topology.Topology, target, local *topology.Node, method, path string, reqBody any, respOut any) error {
	hc, err := c.clientFor(topo, target, local)
	if err != nil {
		return err
	}
	return c.doJSONWithClient(ctx, hc, target.ID, target.Endpoint, method, path, reqBody, respOut)
}

func (c *PeerClient) doJSONWithClient(ctx context.Context, hc *http.Client, targetID, targetEndpoint, method, path string, reqBody any, respOut any) error {
	baseURL := strings.TrimRight(targetEndpoint, "/")
	fullURL := baseURL + path
	var err error

	var rawBody []byte
	var sendBody []byte
	compressed := false
	if reqBody != nil {
		if rm, isRaw := reqBody.(json.RawMessage); isRaw {
			rawBody = []byte(rm)
		} else {
			rawBody, err = json.Marshal(reqBody)
			if err != nil {
				return err
			}
		}
		if len(rawBody) > 1024 {
			if gz, gzErr := GzipCompress(rawBody); gzErr == nil && len(gz) < len(rawBody) {
				sendBody = gz
				compressed = true
			}
		}
		if !compressed {
			sendBody = rawBody
		}
	}

	maxAttempts := int(c.maxTransientRetries.Load()) + 1
	if maxAttempts < 1 || !isIdempotentRequest(method, path) {
		maxAttempts = 1
	}
	baseDelay := time.Duration(c.retryBaseDelay.Load())
	if baseDelay <= 0 {
		baseDelay = 100 * time.Millisecond
	}
	maxBody := c.maxBodyBytes.Load()
	if maxBody <= 0 {
		maxBody = DefaultMaxBodyBytes
	}

	// For data-plane management writes, generate a single idempotency request ID once per logical call
	// so transient transport retries reuse the same X-TreeSync-Request-ID and never double-apply side effects.
	adminReqID := ""
	var adminSignedAt time.Time
	if IsAdminWritePath(method, path) {
		adminReqID = uuid.NewString()
		adminSignedAt = time.Now()
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			shift := attempt - 1
			if shift > 10 {
				shift = 10
			}
			wait := baseDelay << shift
			if wait <= 0 || wait > 5*time.Second {
				wait = 5 * time.Second
			}
			jitter := time.Duration(rand.Int64N(int64(wait/2) + 1))
			timer := time.NewTimer(wait + jitter)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		req, err := http.NewRequestWithContext(ctx, method, fullURL, bytes.NewReader(sendBody))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept-Encoding", "gzip")
		if compressed {
			req.Header.Set("Content-Encoding", "gzip")
		}
		if adminReqID != "" {
			req.Header.Set(HeaderRequestID, adminReqID)
			SignRequestAt(req, c.secret, c.localNodeID, rawBody, adminSignedAt)
		} else {
			SignRequest(req, c.secret, c.localNodeID, rawBody)
		}

		resp, err := hc.Do(req)
		if err != nil {
			lastErr = err
			if attempt+1 < maxAttempts && isTransientTransportErr(ctx, err) {
				continue
			}
			return err
		}

		// Inspect HTTP status BEFORE reading up to maxBody so huge 502/503 proxy/WAF error pages
		// never get misclassified as PayloadTooLargeError (which skips retries & circuit breaking) or blow RAM!
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			errLimit := int64(64 * 1024)
			if maxBody > 0 && maxBody < errLimit {
				errLimit = maxBody
			}
			errBytes, _ := ReadMaybeGzipLimited(io.LimitReader(resp.Body, errLimit), resp.Header.Get("Content-Encoding"), errLimit)
			_ = resp.Body.Close()
			httpErr := &PeerHTTPError{
				PeerID:     targetID,
				StatusCode: resp.StatusCode,
				ErrorCode:  resp.Header.Get("X-TreeSync-Error"),
				Body:       strings.TrimSpace(string(errBytes)),
			}
			if rawHint := strings.TrimSpace(resp.Header.Get("X-TreeSync-Max-Body-Bytes")); rawHint != "" {
				if hint, pErr := strconv.ParseInt(rawHint, 10, 64); pErr == nil && hint > 0 {
					httpErr.MaxBodyBytesHint = hint
				}
			}
			if resp.StatusCode == http.StatusRequestEntityTooLarge && resp.Header.Get("X-TreeSync-Error") == "OVERSIZED_EVENT" {
				var ov OversizedEventError
				if uErr := json.Unmarshal(errBytes, &ov); uErr == nil && (ov.EventID != "" || ov.TableName != "" || ov.EventBytes > 0) {
					httpErr.OversizedEvent = &ov
				}
			}
			lastErr = httpErr
			if attempt+1 < maxAttempts && isRetryablePeerHTTPError(httpErr) {
				continue
			}
			return lastErr
		}

		bodyBytes, readErr := ReadMaybeGzipLimited(resp.Body, resp.Header.Get("Content-Encoding"), maxBody)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if attempt+1 < maxAttempts && isTransientTransportErr(ctx, readErr) {
				continue
			}
			return readErr
		}
		if respOut != nil {
			if len(bodyBytes) == 0 {
				return fmt.Errorf("peer %s returned empty response body for %s %s", targetID, method, path)
			}
			return json.Unmarshal(bodyBytes, respOut)
		}
		return nil
	}
	return lastErr
}

// Pull fetches incremental events routed to c.localNodeID from target, bounded by both row count and uncompressed byte budget.
func (c *PeerClient) Pull(ctx context.Context, topo *topology.Topology, target, local *topology.Node, afterSeq int64, limit int) (*model.PullResponse, error) {
	return c.PullWithMaxBytes(ctx, topo, target, local, afterSeq, limit, c.MaxBodyBytes())
}

// PullWithMaxBytes fetches incremental events routed to c.localNodeID from target with an explicit uncompressed response byte budget.
func (c *PeerClient) PullWithMaxBytes(ctx context.Context, topo *topology.Topology, target, local *topology.Node, afterSeq int64, limit int, maxBytes int64) (*model.PullResponse, error) {
	return c.pullWithSourceEpoch(ctx, topo, target, local, afterSeq, limit, maxBytes, "")
}

// PullAfterVerifiedGap pins the replay request to the same source instance verified during recovery.
func (c *PeerClient) PullAfterVerifiedGap(ctx context.Context, topo *topology.Topology, target, local *topology.Node,
	afterSeq int64, limit int, maxBytes int64, sourceEpoch string,
) (*model.PullResponse, error) {
	return c.pullWithSourceEpoch(ctx, topo, target, local, afterSeq, limit, maxBytes, sourceEpoch)
}

func (c *PeerClient) pullWithSourceEpoch(ctx context.Context, topo *topology.Topology, target, local *topology.Node,
	afterSeq int64, limit int, maxBytes int64, sourceEpoch string,
) (*model.PullResponse, error) {
	q := url.Values{}
	q.Set("for_node", c.localNodeID)
	q.Set("after_seq", strconv.FormatInt(afterSeq, 10))
	q.Set("limit", strconv.Itoa(limit))
	if maxBytes > 0 {
		q.Set("max_bytes", strconv.FormatInt(maxBytes, 10))
	}
	if sourceEpoch != "" {
		q.Set("source_epoch", sourceEpoch)
	}

	var out model.PullResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/pull?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Push sends a batch of SyncEvents to target stamped with c.localNodeID as the sender.
func (c *PeerClient) Push(ctx context.Context, topo *topology.Topology, target, local *topology.Node, events []model.SyncEvent) (*model.PushResponse, error) {
	return c.PushFrom(ctx, topo, target, local, c.localNodeID, events)
}

// PushFrom sends a batch of SyncEvents to target while preserving a distinct logical fromNodeID.
// Used by Control Plane proxy repair so remote nodes know the true logical repair origin (e.g. a child station)
// rather than mistaking the orchestrating ancestor (e.g. Group HQ) as ReceivedFrom and suppressing upward relay.
func (c *PeerClient) PushFrom(ctx context.Context, topo *topology.Topology, target, local *topology.Node, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	if fromNodeID == "" {
		fromNodeID = c.localNodeID
	}
	var receipt struct {
		model.PushResponse
		Applied      *int `json:"applied"`
		SkippedIdemp *int `json:"skipped_idempotent"`
		DLQCount     *int `json:"dlq_count"`
	}
	payload := model.PushRequest{
		FromNodeID: fromNodeID,
		Events:     events,
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/push", payload, &receipt); err != nil {
		return nil, err
	}
	out := receipt.PushResponse
	if out.NodeID != target.ID || out.Error != "" || receipt.Applied == nil || receipt.SkippedIdemp == nil || receipt.DLQCount == nil ||
		*receipt.Applied < 0 || *receipt.SkippedIdemp < 0 || *receipt.DLQCount < 0 {
		return nil, fmt.Errorf("peer %s returned no valid push receipt", target.ID)
	}
	if out.ReceivedEvents != nil && *out.ReceivedEvents != len(events) {
		return nil, fmt.Errorf("peer %s confirmed %d of %d pushed events", target.ID, *out.ReceivedEvents, len(events))
	}
	out.Applied, out.SkippedIdemp, out.DLQCount = *receipt.Applied, *receipt.SkippedIdemp, *receipt.DLQCount
	return &out, nil
}

// PushFromRaw sends a pre-marshaled JSON PushRequest payload (avoiding double json.Marshal on packed batches).
func (c *PeerClient) PushFromRaw(ctx context.Context, topo *topology.Topology, target, local *topology.Node, payload json.RawMessage, eventCount int) (*model.PushResponse, error) {
	var receipt struct {
		model.PushResponse
		Applied      *int `json:"applied"`
		SkippedIdemp *int `json:"skipped_idempotent"`
		DLQCount     *int `json:"dlq_count"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/push", payload, &receipt); err != nil {
		return nil, err
	}
	out := receipt.PushResponse
	if out.NodeID != target.ID || out.Error != "" || receipt.Applied == nil || receipt.SkippedIdemp == nil || receipt.DLQCount == nil ||
		*receipt.Applied < 0 || *receipt.SkippedIdemp < 0 || *receipt.DLQCount < 0 {
		return nil, fmt.Errorf("peer %s returned no valid push receipt", target.ID)
	}
	if out.ReceivedEvents != nil && *out.ReceivedEvents != eventCount {
		return nil, fmt.Errorf("peer %s confirmed %d of %d pushed events", target.ID, *out.ReceivedEvents, eventCount)
	}
	out.Applied, out.SkippedIdemp, out.DLQCount = *receipt.Applied, *receipt.SkippedIdemp, *receipt.DLQCount
	return &out, nil
}

// PushConfig propagates a new versioned ClusterConfig down to target for zero-downtime hot reload.
func (c *PeerClient) PushConfig(ctx context.Context, topo *topology.Topology, target, local *topology.Node, cfg *model.ClusterConfig) error {
	_, err := c.PushConfigWithReceipt(ctx, topo, target, local, cfg)
	return err
}

// PushConfigWithReceipt propagates a new versioned ClusterConfig down to target and returns its activation receipt.
func (c *PeerClient) PushConfigWithReceipt(ctx context.Context, topo *topology.Topology, target, local *topology.Node, cfg *model.ClusterConfig) (*model.ApplyConfigReceipt, error) {
	var receipt model.ApplyConfigReceipt
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/config/apply", cfg, &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}

// FetchSnapshotPage pulls one page of scoped initial snapshot rows from target.
func (c *PeerClient) FetchSnapshotPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, forNode, afterPK string, limit int) (*model.SnapshotPage, error) {
	return c.FetchSnapshotPageWithHLC(ctx, topo, target, local, tableName, forNode, afterPK, limit, "")
}

// FetchSnapshotPageWithHLC pulls one page of scoped initial snapshot rows from target, optionally pinning
// snapshotHLC from page 1 so multi-page table bootstraps stamp a single consistent point-in-time HLC floor.
func (c *PeerClient) FetchSnapshotPageWithHLC(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, forNode, afterPK string, limit int, snapshotHLC string) (*model.SnapshotPage, error) {
	q := url.Values{}
	q.Set("table", tableName)
	q.Set("for_node", forNode)
	q.Set("after_pk", afterPK)
	q.Set("limit", strconv.Itoa(limit))
	if snapshotHLC != "" {
		q.Set("snapshot_hlc", snapshotHLC)
	}
	var out model.SnapshotPage
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/snapshot?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *PeerClient) FetchOnlineSnapshotPage(ctx context.Context, topo *topology.Topology, source, local *topology.Node, table, afterPK, snapshotID string, limit int) (*model.SnapshotPage, error) {
	q := url.Values{"table": {table}, "for_node": {local.ID}, "after_pk": {afterPK}, "limit": {strconv.Itoa(limit)},
		"max_bytes": {strconv.FormatInt(c.MaxBodyBytes(), 10)}}
	if snapshotID != "" {
		q.Set("snapshot_id", snapshotID)
	}
	var out model.SnapshotPage
	if err := c.doJSON(ctx, topo, source, local, http.MethodGet, "/api/v1/sync/snapshot?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *PeerClient) CloseSnapshot(ctx context.Context, topo *topology.Topology, source, local *topology.Node, table, snapshotID string) error {
	q := url.Values{"table": {table}, "for_node": {local.ID}, "snapshot_id": {snapshotID}}
	return c.doJSON(ctx, topo, source, local, http.MethodDelete, "/api/v1/sync/snapshot?"+q.Encode(), nil, nil)
}

// AuditBucketsRequest requests 16-bucket Merkle checksums from target for consistency verification.
// When BucketIDs is specified (Phase 2 of Two-Phase Merkle), only row hashes and rows belonging
// to the requested divergent buckets are computed and returned.
type AuditBucketsRequest struct {
	ConsistentSnapshot bool     `json:"consistent_snapshot,omitempty"`
	TableName          string   `json:"table_name"`
	ScopeNodeID        string   `json:"scope_node_id"`
	EdgeID             string   `json:"edge_id,omitempty"`
	EdgeRole           string   `json:"edge_role,omitempty"` // "source" (apply edge projection) | "target" (read target table)
	IncludeRowHashes   bool     `json:"include_row_hashes"`
	BucketIDs          []int    `json:"bucket_ids,omitempty"`
	HashVersion        int      `json:"hash_version,omitempty"`
	ExpectedColumns    []string `json:"expected_columns,omitempty"` // Optional projected source column set for IGNORE_EXTRA_COLS parity
}

type AuditBucketsResponse struct {
	ConsistentSnapshot bool                      `json:"consistent_snapshot,omitempty"`
	NodeID             string                    `json:"node_id"`
	HashVersion        int                       `json:"hash_version,omitempty"`
	ResolvedPK         string                    `json:"resolved_pk,omitempty"`
	ProjectedColumns   []string                  `json:"projected_columns,omitempty"`
	Buckets            []model.AuditBucket       `json:"buckets"`
	Rows               map[string]map[string]any `json:"rows,omitempty"`
}

type RowMetaBatchRequest struct {
	TableName string   `json:"table_name"`
	PKValues  []string `json:"pk_values"`
}

type RowMetaBatchResponse struct {
	NodeID string                       `json:"node_id"`
	Metas  map[string]*conflict.RowMeta `json:"metas"`
}

type NodeGapsResponse struct {
	NodeID string                   `json:"node_id"`
	Gaps   []model.HistoryGapRecord `json:"gaps"`
}

func (r *AuditBucketsResponse) UnmarshalJSON(data []byte) error {
	type alias AuditBucketsResponse
	var aux alias
	if err := model.DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	for _, row := range aux.Rows {
		model.NormalizeJSONMap(row)
	}
	*r = AuditBucketsResponse(aux)
	return nil
}

func (c *PeerClient) doJSONLong(ctx context.Context, topo *topology.Topology, target, local *topology.Node, method, path string, reqBody any, respOut any) error {
	hc, err := c.clientFor(topo, target, local)
	if err != nil {
		return err
	}
	return c.doJSONWithClient(ctx, longOpHTTPClient(hc), target.ID, target.Endpoint, method, path, reqBody, respOut)
}

func (c *PeerClient) FetchAuditBuckets(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req AuditBucketsRequest) (*AuditBucketsResponse, error) {
	var out AuditBucketsResponse
	if err := c.doJSONLong(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/audit/buckets", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// FetchRowMetaBatch fetches sidecar _sync_row_meta entries (including delete tombstones) for a batch of PKs.
func (c *PeerClient) FetchRowMetaBatch(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName string, pkValues []string) (map[string]*conflict.RowMeta, error) {
	if len(pkValues) == 0 {
		return map[string]*conflict.RowMeta{}, nil
	}
	var out RowMetaBatchResponse
	req := RowMetaBatchRequest{TableName: tableName, PKValues: pkValues}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/row-meta/batch", req, &out); err != nil {
		return nil, err
	}
	if out.Metas == nil {
		return map[string]*conflict.RowMeta{}, nil
	}
	return out.Metas, nil
}

// FetchHistoryGaps fetches durable history gap records (Binlog purge / Outbox force-prune) from a remote node.
func (c *PeerClient) FetchHistoryGaps(ctx context.Context, topo *topology.Topology, target, local *topology.Node) ([]model.HistoryGapRecord, error) {
	var out NodeGapsResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/gaps", nil, &out); err != nil {
		return nil, err
	}
	return out.Gaps, nil
}

// ResolveHistoryGap marks a specific history gap record as RESOLVED on a remote node.
func (c *PeerClient) ResolveHistoryGap(ctx context.Context, topo *topology.Topology, target, local *topology.Node, gapID string) error {
	return c.ResolveHistoryGapWithNote(ctx, topo, target, local, gapID, "", nil)
}

// ResolveHistoryGapWithNote marks a specific history gap record as RESOLVED on a remote node with an audit note.
func (c *PeerClient) ResolveHistoryGapWithNote(ctx context.Context, topo *topology.Topology, target, local *topology.Node, gapID, note string, historyComplete *bool, expectedRevision ...*int64) error {
	payload := map[string]any{"gap_id": gapID}
	if note != "" {
		payload["note"] = note
	}
	if historyComplete != nil {
		payload["history_complete"] = *historyComplete
	}
	if len(expectedRevision) > 0 && expectedRevision[0] != nil {
		payload["expected_revision"] = *expectedRevision[0]
	}
	var result struct {
		Resolved bool `json:"resolved"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/gaps/resolve", payload, &result); err != nil {
		return err
	}
	if !result.Resolved {
		return fmt.Errorf("history gap %q not found on %s", gapID, target.ID)
	}
	return nil
}

// Health pings target's health endpoint with a strict 2.5s upper bound so a crashed/blackholed
// keep-alive socket never stalls circuit-breaker detection or failover bypass for 15s.
func (c *PeerClient) Health(ctx context.Context, topo *topology.Topology, target, local *topology.Node) (*model.NodeRuntimeStats, error) {
	probeCtx := ctx
	var cancel context.CancelFunc
	const maxHealthTimeout = 2500 * time.Millisecond
	if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > maxHealthTimeout {
		probeCtx, cancel = context.WithTimeout(ctx, maxHealthTimeout)
		defer cancel()
	}
	var out model.NodeRuntimeStats
	if err := c.doJSON(probeCtx, topo, target, local, http.MethodGet, "/api/v1/sync/health", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// FetchConflicts fetches conflict records from a remote node (control-plane federation).
func (c *PeerClient) FetchConflicts(ctx context.Context, topo *topology.Topology, target, local *topology.Node, status string) ([]model.ConflictRecord, error) {
	page, err := c.FetchConflictsPaged(ctx, topo, target, local, storage.ConflictQuery{
		Status: status,
		Limit:  100,
	})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
}

// FetchConflictsPaged fetches filtered, paginated conflict records + totals from a remote node.
func (c *PeerClient) FetchConflictsPaged(ctx context.Context, topo *topology.Topology, target, local *topology.Node, query storage.ConflictQuery) (*storage.ConflictPage, error) {
	q := url.Values{}
	if query.Status != "" {
		q.Set("status", query.Status)
	}
	if query.Search != "" {
		q.Set("q", query.Search)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.Offset > 0 {
		q.Set("offset", strconv.Itoa(query.Offset))
	}
	var out storage.ConflictPage
	if err := c.fetchAuditPage(ctx, topo, target, local, "/api/v1/sync/conflicts?"+q.Encode(), "conflicts", true, &out); err != nil {
		return nil, err
	}
	if out.Items == nil {
		out.Items = []model.ConflictRecord{}
	}
	return &out, nil
}

// ResolveRemoteConflict resolves a manual conflict on a remote node.
func (c *PeerClient) ResolveRemoteConflict(ctx context.Context, topo *topology.Topology, target, local *topology.Node, conflictID, choice string, customData map[string]any) (*model.SyncEvent, error) {
	req := map[string]any{"conflict_id": conflictID, "choice": choice, "custom_data": customData}
	var out struct {
		Event *model.SyncEvent `json:"event"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/conflicts/resolve", req, &out); err != nil {
		return nil, err
	}
	return out.Event, nil
}

// FetchDLQ fetches DLQ records from a remote node.
func (c *PeerClient) FetchDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, status string) ([]model.DLQRecord, error) {
	page, err := c.FetchDLQPaged(ctx, topo, target, local, storage.DLQQuery{
		Status:         status,
		Limit:          100,
		IncludePayload: true,
	})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
}

// FetchDLQPaged fetches filtered, paginated DLQ records + totals from a remote node.
func (c *PeerClient) FetchDLQPaged(ctx context.Context, topo *topology.Topology, target, local *topology.Node, query storage.DLQQuery) (*storage.DLQPage, error) {
	q := url.Values{}
	if query.Status != "" {
		q.Set("status", query.Status)
	}
	if query.Search != "" {
		q.Set("q", query.Search)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.Offset > 0 {
		q.Set("offset", strconv.Itoa(query.Offset))
	}
	if !query.IncludePayload {
		q.Set("include_payload", "0")
	}
	var out storage.DLQPage
	if err := c.fetchAuditPage(ctx, topo, target, local, "/api/v1/sync/dlq?"+q.Encode(), "items", true, &out); err != nil {
		return nil, err
	}
	if out.Items == nil {
		out.Items = []model.DLQRecord{}
	}
	return &out, nil
}

// FetchDLQDetail fetches a single full DLQ record (including full event payload) from a remote node.
func (c *PeerClient) FetchDLQDetail(ctx context.Context, topo *topology.Topology, target, local *topology.Node, dlqID string) (*model.DLQRecord, error) {
	q := url.Values{}
	q.Set("dlq_id", dlqID)
	var out struct {
		Item *model.DLQRecord `json:"item"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/dlq/detail?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Item, nil
}

// RetryRemoteDLQ retries a quarantined DLQ record on a remote node.
func (c *PeerClient) RetryRemoteDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, dlqID string) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/dlq/retry", map[string]string{"dlq_id": dlqID}, nil)
}

// DismissRemoteDLQ dismisses a DLQ record on a remote node.
func (c *PeerClient) DismissRemoteDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, dlqID string) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/dlq/dismiss", map[string]string{"dlq_id": dlqID}, nil)
}

// FetchEvents fetches recent outbox events from a remote node.
func (c *PeerClient) FetchEvents(ctx context.Context, topo *topology.Topology, target, local *topology.Node, limit int) ([]model.SyncEvent, error) {
	page, err := c.FetchEventsPaged(ctx, topo, target, local, storage.EventQuery{
		Limit:          limit,
		IncludePayload: true,
	})
	if err != nil {
		return nil, err
	}
	return page.Events, nil
}

// FetchEventsPaged fetches filtered, paginated outbox events + total count from a remote node.
func (c *PeerClient) FetchEventsPaged(ctx context.Context, topo *topology.Topology, target, local *topology.Node, query storage.EventQuery) (*storage.EventPage, error) {
	q := url.Values{}
	if query.Op != "" {
		q.Set("op", query.Op)
	}
	if query.Search != "" {
		q.Set("q", query.Search)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.Offset > 0 {
		q.Set("offset", strconv.Itoa(query.Offset))
	}
	if !query.IncludePayload {
		q.Set("include_payload", "0")
	}
	var out storage.EventPage
	if err := c.fetchAuditPage(ctx, topo, target, local, "/api/v1/sync/events?"+q.Encode(), "events", false, &out); err != nil {
		return nil, err
	}
	if out.Events == nil {
		out.Events = []model.SyncEvent{}
	}
	return &out, nil
}

func (c *PeerClient) fetchAuditPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, path, collection string, hasPending bool, out any) error {
	var raw json.RawMessage
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, path, nil, &raw); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("peer %s returned an invalid audit page: %w", target.ID, err)
	}
	if _, present := fields[collection]; !present {
		return fmt.Errorf("peer %s returned no %s in the audit page", target.ID, collection)
	}
	countFields := []string{"total"}
	if hasPending {
		countFields = append(countFields, "pending_total")
	}
	for _, field := range countFields {
		var count *int64
		if err := json.Unmarshal(fields[field], &count); err != nil || count == nil || *count < 0 {
			return fmt.Errorf("peer %s returned an invalid %s in the audit page", target.ID, field)
		}
	}
	return json.Unmarshal(raw, out)
}

// FetchEventDetail fetches a single full outbox event (including before/after JSON) from a remote node.
func (c *PeerClient) FetchEventDetail(ctx context.Context, topo *topology.Topology, target, local *topology.Node, eventID string) (*model.SyncEvent, error) {
	q := url.Values{}
	q.Set("event_id", eventID)
	var out struct {
		Event *model.SyncEvent `json:"event"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/events/detail?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Event, nil
}

// TriggerRemoteSync asks a remote node to run one immediate capture + sync cycle.
func (c *PeerClient) TriggerRemoteSync(ctx context.Context, topo *topology.Topology, target, local *topology.Node) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/trigger", nil, nil)
}

// ApplySnapshotPageRequest pushes a scoped snapshot page top-down from parent/group to a descendant node.
type ApplySnapshotPageRequest struct {
	OriginNodeID string              `json:"origin_node_id"`
	OriginLevel  int                 `json:"origin_level"`
	Page         *model.SnapshotPage `json:"page"`
}

const OnlineSnapshotApplyPath = "/api/v1/sync/snapshot/session/apply"

// PushSnapshotPage sends one scoped snapshot page top-down to target (firewall-compliant when child cannot dial group!).
func (c *PeerClient) PushSnapshotPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req ApplySnapshotPageRequest) (int, error) {
	var out struct {
		AppliedRows int `json:"applied_rows"`
	}
	path := "/api/v1/sync/snapshot/apply"
	if req.Page != nil && req.Page.Boundary != nil {
		path = OnlineSnapshotApplyPath
	}
	err := c.doJSON(ctx, topo, target, local, http.MethodPost, path, req, &out)
	return out.AppliedRows, err
}

// RemoteTableRowsQuery configures paginated and filtered workbench reads against a remote node.
type RemoteTableRowsQuery struct {
	Table      string
	AfterPK    string
	Limit      int
	PKExact    string
	Search     string
	MaxCellLen int
}

// RemoteTableRowsResponse carries queried rows, pagination cursors, and column schema for a configured sync table.
type RemoteTableRowsResponse struct {
	NodeID        string            `json:"node_id"`
	Table         string            `json:"table"`
	PKCol         string            `json:"pk_col"`
	Columns       []string          `json:"columns"`
	Rows          []map[string]any  `json:"rows"`
	RowKeys       []string          `json:"row_keys,omitempty"`
	OwnerMode     string            `json:"owner_mode,omitempty"`
	RowOwners     map[string]string `json:"row_owners,omitempty"`
	HasMore       bool              `json:"has_more"`
	NextAfterPK   string            `json:"next_after_pk,omitempty"`
	Limit         int               `json:"limit"`
	TruncatedCols bool              `json:"truncated_cols,omitempty"`
	TotalApprox   int64             `json:"total_approx,omitempty"`
}

func (r *RemoteTableRowsResponse) UnmarshalJSON(data []byte) error {
	type alias RemoteTableRowsResponse
	var aux alias
	if err := model.DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	for _, row := range aux.Rows {
		model.NormalizeJSONMap(row)
	}
	*r = RemoteTableRowsResponse(aux)
	return nil
}

func (c *PeerClient) FetchRemoteTableRows(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName string) (*RemoteTableRowsResponse, error) {
	return c.FetchRemoteTableRowsPage(ctx, topo, target, local, RemoteTableRowsQuery{Table: tableName})
}

func (c *PeerClient) FetchRemoteTableRowsPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req RemoteTableRowsQuery) (*RemoteTableRowsResponse, error) {
	q := url.Values{}
	q.Set("table", req.Table)
	if req.AfterPK != "" {
		q.Set("after_pk", req.AfterPK)
	}
	if req.Limit > 0 {
		q.Set("limit", strconv.Itoa(req.Limit))
	}
	if req.PKExact != "" {
		q.Set("pk", req.PKExact)
	}
	if req.Search != "" {
		q.Set("q", req.Search)
	}
	if req.MaxCellLen > 0 {
		q.Set("max_cell_len", strconv.Itoa(req.MaxCellLen))
	}
	var out RemoteTableRowsResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/table/rows?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *PeerClient) UpsertRemoteTableRow(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName string, row map[string]any) error {
	q := url.Values{}
	q.Set("table", tableName)
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/table/rows?"+q.Encode(), row, nil)
}

func (c *PeerClient) DeleteRemoteTableRow(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, pk string) error {
	q := url.Values{}
	q.Set("table", tableName)
	q.Set("pk", pk)
	return c.doJSON(ctx, topo, target, local, http.MethodDelete, "/api/v1/sync/table/rows?"+q.Encode(), nil, nil)
}

// TriggerRemoteSnapshot asks a remote node to pull a full scoped snapshot of tableName from sourceNodeID.
func (c *PeerClient) TriggerRemoteSnapshot(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, sourceNodeID string) (int, error) {
	var out struct {
		AppliedRows int `json:"applied_rows"`
	}
	err := c.doJSONLong(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/snapshot/bootstrap", map[string]string{
		"table_name":     tableName,
		"source_node_id": sourceNodeID,
	}, &out)
	return out.AppliedRows, err
}

// SchemaSnapshotResponse carries neutral TableSchemas and FK dependencies for whole-DB bootstrap.
type SchemaSnapshotResponse struct {
	NodeID      string                 `json:"node_id"`
	Schemas     []*storage.TableSchema `json:"schemas"`
	FKDeps      map[string][]string    `json:"fk_deps,omitempty"`
	SkippedNoPK []string               `json:"skipped_no_pk,omitempty"`
}

// SchemaApplyRequest pushes one neutral TableSchema top-down so target creates missing tables or adds missing columns,
// or runs a non-destructive precheck (DryRun=true) to report precision/length narrowing before any write occurs.
type SchemaApplyRequest struct {
	Schema         *storage.TableSchema `json:"schema"`
	DryRun         bool                 `json:"dry_run,omitempty"`
	AllowNarrowing bool                 `json:"allow_narrowing,omitempty"`
}

// SchemaApplyResponse reports safe additive DDL applied on the target node and any per-column compatibility diff.
type SchemaApplyResponse struct {
	TableCreated  bool                               `json:"table_created"`
	ColumnsAdded  int                                `json:"columns_added"`
	Diff          *storage.SchemaDiff                `json:"diff,omitempty"`
	ColumnIssues  []storage.ColumnCompatibilityIssue `json:"column_issues,omitempty"`
	UnsafeChanges []string                           `json:"unsafe_changes,omitempty"`
}

// FetchSchemas fetches all synced table schemas and FK dependencies from target.
func (c *PeerClient) FetchSchemas(ctx context.Context, topo *topology.Topology, target, local *topology.Node) (*SchemaSnapshotResponse, error) {
	var out SchemaSnapshotResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/schema", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CheckTableSchema performs a non-destructive schema compatibility precheck against target without executing DDL.
func (c *PeerClient) CheckTableSchema(ctx context.Context, topo *topology.Topology, target, local *topology.Node, schema *storage.TableSchema) (*SchemaApplyResponse, error) {
	var out SchemaApplyResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/schema/apply", SchemaApplyRequest{
		Schema: schema,
		DryRun: true,
	}, &out); err != nil {
		return nil, err
	}
	if out.Diff == nil {
		return nil, fmt.Errorf("peer %s returned no schema diff", target.ID)
	}
	return &out, nil
}

// PushTableSchema sends a neutral TableSchema top-down to target for dialect-adapted CREATE TABLE / ADD COLUMN.
func (c *PeerClient) PushTableSchema(ctx context.Context, topo *topology.Topology, target, local *topology.Node, schema *storage.TableSchema) (*SchemaApplyResponse, error) {
	var out SchemaApplyResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/schema/apply", SchemaApplyRequest{Schema: schema}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AssignOwnerRequest requests a zero-intrusion sidecar row ownership transfer on a remote node.
type AssignOwnerRequest struct {
	TableName   string `json:"table_name"`
	PKValue     string `json:"pk_value"`
	OwnerNodeID string `json:"owner_node_id"`
}

// AssignOwnerResponse acknowledges a sidecar row ownership transfer.
type AssignOwnerResponse struct {
	Status      string `json:"status"`
	NodeID      string `json:"node_id"`
	TableName   string `json:"table_name"`
	PKValue     string `json:"pk_value"`
	OwnerNodeID string `json:"owner_node_id"`
	EventID     string `json:"event_id"`
}

// AssignRemoteOwner invokes zero-intrusion sidecar ownership transfer on a remote Data Plane node.
func (c *PeerClient) AssignRemoteOwner(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req AssignOwnerRequest) (*AssignOwnerResponse, error) {
	var out AssignOwnerResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/ownership/assign", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// TriggerRemoteSchemaDiscover asks a remote node to run local table/column discovery & safe DDL broadcast immediately.
func (c *PeerClient) TriggerRemoteSchemaDiscover(ctx context.Context, topo *topology.Topology, target, local *topology.Node) (*model.SchemaDiscoveryReport, error) {
	var out model.SchemaDiscoveryReport
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/schema/discover", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
