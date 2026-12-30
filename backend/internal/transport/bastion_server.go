package transport

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/subtle"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
)

// BastionServerOptions configures optional target access controls and persistent host key for the built-in SSH jump-host.
type BastionServerOptions struct {
	// AllowedTargets optionally restricts direct-tcpip forwarding to specific host:port or host:* targets
	// (e.g. ["10.0.1.10:27310", "group-hq:*"]). Empty allows all targets (backward compatible default).
	AllowedTargets []string
	// HostKeyPath optionally points to a PEM-encoded SSH private host key file so the bastion keeps a stable
	// fingerprint across restarts for client known_hosts_path / host_key_fingerprint verification.
	HostKeyPath string
}

// ServeSSHBastion starts a lightweight RFC 4254 `direct-tcpip` SSH jump-host server
// used for Docker E2E testing and lightweight bastion tunneling.
func ServeSSHBastion(ctx context.Context, listenAddr, username, password string) error {
	return ServeSSHBastionWithOptions(ctx, listenAddr, username, password, BastionServerOptions{})
}

type bastionConnTracker struct {
	mu             sync.Mutex
	closed         bool // draining: reject new workers/connections so wg.Add never races wg.Wait
	forceClosed    bool // drain deadline expired: force-close all sockets including already-admitted workers
	conns          map[net.Conn]struct{}
	sshControlConn map[net.Conn]int // active forwarded direct-tcpip channel count per SSH control connection
	wg             sync.WaitGroup
}

func (t *bastionConnTracker) add(c net.Conn) bool {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = c.Close()
		return false
	}
	if t.conns == nil {
		t.conns = make(map[net.Conn]struct{})
	}
	t.conns[c] = struct{}{}
	t.mu.Unlock()
	return true
}

// trackActiveWorkerConn registers a destination socket opened by an ALREADY-admitted worker.
// It succeeds throughout the graceful drain window (when closed=true, forceClosed=false) so an
// in-flight accepted SSH channel is never aborted mid-flight before the drain timeout expires.
func (t *bastionConnTracker) trackActiveWorkerConn(c net.Conn) bool {
	t.mu.Lock()
	if t.forceClosed {
		t.mu.Unlock()
		_ = c.Close()
		return false
	}
	if t.conns == nil {
		t.conns = make(map[net.Conn]struct{})
	}
	t.conns[c] = struct{}{}
	t.mu.Unlock()
	return true
}

func (t *bastionConnTracker) addConnAndWorker(c net.Conn) bool {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = c.Close()
		return false
	}
	if t.conns == nil {
		t.conns = make(map[net.Conn]struct{})
	}
	if t.sshControlConn == nil {
		t.sshControlConn = make(map[net.Conn]int)
	}
	t.conns[c] = struct{}{}
	t.sshControlConn[c] = 0
	t.wg.Add(1)
	t.mu.Unlock()
	return true
}

func (t *bastionConnTracker) tryAddChannelWorker(controlConn net.Conn) bool {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	if t.sshControlConn == nil {
		t.sshControlConn = make(map[net.Conn]int)
	}
	t.sshControlConn[controlConn]++
	t.wg.Add(1)
	t.mu.Unlock()
	return true
}

func (t *bastionConnTracker) doneChannelWorker(controlConn net.Conn) {
	var closeIdle net.Conn
	t.mu.Lock()
	if n := t.sshControlConn[controlConn]; n > 1 {
		t.sshControlConn[controlConn] = n - 1
	} else {
		t.sshControlConn[controlConn] = 0
		if t.closed {
			closeIdle = controlConn
		}
	}
	t.mu.Unlock()
	if closeIdle != nil {
		_ = closeIdle.Close()
	}
	t.wg.Done()
}

func (t *bastionConnTracker) remove(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	delete(t.sshControlConn, c)
	t.mu.Unlock()
}

func (t *bastionConnTracker) closeAll() {
	t.mu.Lock()
	t.closed = true
	t.forceClosed = true
	toClose := make([]net.Conn, 0, len(t.conns))
	for c := range t.conns {
		toClose = append(toClose, c)
	}
	t.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (t *bastionConnTracker) drain(timeout time.Duration) {
	// Reject new workers/connections BEFORE starting wg.Wait() so wg.Add(1) can NEVER race wg.Wait()!
	// Close idle SSH control connections (0 active forwarded channels) immediately so shutdown does not stall 3s!
	t.mu.Lock()
	t.closed = true
	var idleControl []net.Conn
	for c, active := range t.sshControlConn {
		if active == 0 {
			idleControl = append(idleControl, c)
		}
	}
	t.mu.Unlock()
	for _, c := range idleControl {
		_ = c.Close()
	}
	done := make(chan struct{})
	go func() {
		t.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.closeAll()
		select {
		case <-done:
		case <-time.After(time.Second):
		}
	}
}

type bastionIPLimiter struct {
	mu           sync.Mutex
	preAuthCount map[string]int
	authFailures map[string][]time.Time
	lastPrune    time.Time
}

func bastionClientIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	host := addr.String()
	if h, _, err := net.SplitHostPort(host); err == nil && h != "" {
		return h
	}
	return host
}

func (l *bastionIPLimiter) acquirePreAuth(ip string) bool {
	if ip == "" {
		return true
	}
	const maxPerIPPreAuth = 8
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.preAuthCount == nil {
		l.preAuthCount = make(map[string]int)
	}
	if l.preAuthCount[ip] >= maxPerIPPreAuth {
		return false
	}
	l.preAuthCount[ip]++
	return true
}

func (l *bastionIPLimiter) releasePreAuth(ip string) {
	if ip == "" {
		return
	}
	l.mu.Lock()
	if n := l.preAuthCount[ip]; n <= 1 {
		delete(l.preAuthCount, ip)
	} else {
		l.preAuthCount[ip] = n - 1
	}
	l.mu.Unlock()
}

func (l *bastionIPLimiter) allowAuthAttempt(ip string) bool {
	if ip == "" {
		return true
	}
	const (
		authFailWindow = time.Minute
		authMaxFails   = 30
		maxTrackedIPs  = 4096
	)
	now := time.Now()
	cutoff := now.Add(-authFailWindow)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.authFailures == nil {
		l.authFailures = make(map[string][]time.Time)
	}
	if len(l.authFailures) > 512 && now.Sub(l.lastPrune) >= 10*time.Second {
		l.lastPrune = now
		for k, ts := range l.authFailures {
			if len(ts) == 0 || ts[len(ts)-1].Before(cutoff) {
				delete(l.authFailures, k)
			}
		}
	}
	prev := l.authFailures[ip]
	kept := prev[:0]
	for _, t := range prev {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) == 0 {
		delete(l.authFailures, ip)
	} else {
		l.authFailures[ip] = kept
	}
	if len(kept) >= authMaxFails {
		return false
	}
	if _, exists := l.authFailures[ip]; !exists && len(l.authFailures) >= maxTrackedIPs {
		return false
	}
	return true
}

func (l *bastionIPLimiter) recordAuthFailure(ip string) {
	if ip == "" {
		return
	}
	l.mu.Lock()
	if l.authFailures == nil {
		l.authFailures = make(map[string][]time.Time)
	}
	if len(l.authFailures) < 4096 || len(l.authFailures[ip]) > 0 {
		l.authFailures[ip] = append(l.authFailures[ip], time.Now())
	}
	l.mu.Unlock()
}

// ServeSSHBastionWithOptions starts the RFC 4254 SSH jump-host with optional target allowlisting,
// hardened handshakes, and graceful active-tunnel draining on context cancellation.
func ServeSSHBastionWithOptions(ctx context.Context, listenAddr, username, password string, opts BastionServerOptions) error {
	if strings.TrimSpace(username) == "" || password == "" {
		return fmt.Errorf("bastion username and password must be non-empty")
	}
	var signer ssh.Signer
	if kp := strings.TrimSpace(opts.HostKeyPath); kp != "" {
		pemBytes, err := os.ReadFile(kp)
		if err != nil {
			return fmt.Errorf("read bastion host key %s: %w", kp, err)
		}
		signer, err = ssh.ParsePrivateKey(pemBytes)
		if err != nil {
			return fmt.Errorf("parse bastion host key %s: %w", kp, err)
		}
	} else {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			return fmt.Errorf("generate host key: %w", err)
		}
		signer, err = ssh.NewSignerFromKey(key)
		if err != nil {
			return fmt.Errorf("create host signer: %w", err)
		}
	}

	ipLim := &bastionIPLimiter{}
	userBytes := []byte(username)
	passBytes := []byte(password)
	cfg := &ssh.ServerConfig{
		MaxAuthTries: 6,
		PasswordCallback: func(c ssh.ConnMetadata, pass []byte) (*ssh.Permissions, error) {
			ip := bastionClientIP(c.RemoteAddr())
			if !ipLim.allowAuthAttempt(ip) {
				return nil, fmt.Errorf("too many failed bastion auth attempts")
			}
			uOK := subtle.ConstantTimeCompare([]byte(c.User()), userBytes) == 1
			pOK := subtle.ConstantTimeCompare(pass, passBytes) == 1
			if uOK && pOK {
				return nil, nil
			}
			ipLim.recordAuthFailure(ip)
			return nil, fmt.Errorf("invalid bastion credentials for user %q", c.User())
		},
	}
	cfg.AddHostKey(signer)

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen bastion %s: %w", listenAddr, err)
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	log.Printf("[TreeSync Bastion] SSH jump-host listening on %s (user=%s, allowlist=%d)", listenAddr, username, len(opts.AllowedTargets))

	const (
		maxBastionConns   = 512
		maxBastionPreAuth = 64
	)
	connSem := make(chan struct{}, maxBastionConns)
	preAuthSem := make(chan struct{}, maxBastionPreAuth)

	tracker := &bastionConnTracker{}
	for {
		rawConn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				// Gracefully allow active forwarded TCP channels up to 3s to finish in-flight HTTP batches
				// before closing remaining sockets on shutdown.
				tracker.drain(3 * time.Second)
				return nil
			case <-time.After(50 * time.Millisecond):
				continue
			}
		}
		select {
		case connSem <- struct{}{}:
		default:
			_ = rawConn.Close()
			continue
		}
		if !tracker.addConnAndWorker(rawConn) {
			<-connSem
			continue
		}
		go func(nc net.Conn) {
			defer func() { <-connSem }()
			defer tracker.wg.Done()
			defer tracker.remove(nc)
			handleBastionConn(ctx, nc, cfg, opts.AllowedTargets, tracker, preAuthSem, ipLim)
		}(rawConn)
	}
}

func bastionTargetAllowed(destAddr string, destPort uint32, allowlist []string) bool {
	if len(allowlist) == 0 {
		return true
	}
	target := net.JoinHostPort(destAddr, fmt.Sprintf("%d", destPort))
	for _, entry := range allowlist {
		rule := strings.TrimSpace(entry)
		if rule == "" {
			continue
		}
		if rule == "*" || rule == target {
			return true
		}
		if host, port, err := net.SplitHostPort(rule); err == nil {
			if strings.EqualFold(host, destAddr) && (port == "*" || port == fmt.Sprintf("%d", destPort)) {
				return true
			}
		} else if strings.EqualFold(rule, destAddr) {
			return true
		}
	}
	return false
}

func handleBastionConn(ctx context.Context, nc net.Conn, cfg *ssh.ServerConfig, allowlist []string, tracker *bastionConnTracker, preAuthSem chan struct{}, ipLim *bastionIPLimiter) {
	defer nc.Close()
	clientIP := bastionClientIP(nc.RemoteAddr())
	if ipLim != nil && !ipLim.acquirePreAuth(clientIP) {
		return
	}
	if preAuthSem != nil {
		select {
		case preAuthSem <- struct{}{}:
		default:
			if ipLim != nil {
				ipLim.releasePreAuth(clientIP)
			}
			return
		}
	}
	// Bound SSH handshake to 10s to defend against slowloris / unauthenticated stalled sockets.
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	sshConn, chans, reqs, err := ssh.NewServerConn(nc, cfg)
	if preAuthSem != nil {
		<-preAuthSem
	}
	if ipLim != nil {
		ipLim.releasePreAuth(clientIP)
	}
	if err != nil {
		return
	}
	_ = nc.SetDeadline(time.Time{})
	defer sshConn.Close()
	go func() {
		for req := range reqs {
			if req.WantReply {
				// Reply true only to SSH keepalive probes; reject unknown global requests (e.g. tcpip-forward).
				_ = req.Reply(strings.HasPrefix(req.Type, "keepalive@"), nil)
			}
		}
	}()

	// Handle each direct-tcpip channel open concurrently (bounded by semaphore) so one slow
	// destination DialTimeout(5s) never head-of-line blocks sibling channels on the same SSH mux.
	chanSem := make(chan struct{}, 128)
	for newChan := range chans {
		if newChan.ChannelType() != "direct-tcpip" {
			_ = newChan.Reject(ssh.UnknownChannelType, "only direct-tcpip supported")
			continue
		}
		select {
		case chanSem <- struct{}{}:
		default:
			_ = newChan.Reject(ssh.ResourceShortage, "bastion concurrent channel limit reached")
			continue
		}
		if tracker != nil && !tracker.tryAddChannelWorker(nc) {
			<-chanSem
			_ = newChan.Reject(ssh.Prohibited, "bastion shutting down")
			continue
		}
		go func(chReq ssh.NewChannel) {
			if tracker != nil {
				defer tracker.doneChannelWorker(nc)
			}
			defer func() { <-chanSem }()
			var payload struct {
				DestAddr   string
				DestPort   uint32
				OriginAddr string
				OriginPort uint32
			}
			if err := ssh.Unmarshal(chReq.ExtraData(), &payload); err != nil {
				_ = chReq.Reject(ssh.Prohibited, err.Error())
				return
			}
			if payload.DestPort == 0 || payload.DestPort > 65535 {
				_ = chReq.Reject(ssh.Prohibited, "invalid destination port")
				return
			}
			if !bastionTargetAllowed(payload.DestAddr, payload.DestPort, allowlist) {
				_ = chReq.Reject(ssh.Prohibited, "target not in bastion allowlist")
				return
			}
			target := net.JoinHostPort(payload.DestAddr, fmt.Sprintf("%d", payload.DestPort))
			dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
			dest, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", target)
			dialCancel()
			if err != nil {
				_ = chReq.Reject(ssh.ConnectionFailed, err.Error())
				return
			}
			ch, chReqs, err := chReq.Accept()
			if err != nil {
				_ = dest.Close()
				return
			}
			go ssh.DiscardRequests(chReqs)
			if tracker != nil {
				if !tracker.trackActiveWorkerConn(dest) {
					_ = ch.Close()
					return
				}
				defer tracker.remove(dest)
			}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, _ = io.Copy(dest, ch)
				if tc, ok := dest.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				}
			}()
			go func() {
				defer wg.Done()
				_, _ = io.Copy(ch, dest)
				_ = ch.CloseWrite()
			}()
			wg.Wait()
			_ = ch.Close()
			_ = dest.Close()
		}(newChan)
	}
}
