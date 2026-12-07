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
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
)

// BastionServerOptions configures optional target access controls for the built-in SSH jump-host.
type BastionServerOptions struct {
	// AllowedTargets optionally restricts direct-tcpip forwarding to specific host:port or host:* targets
	// (e.g. ["10.0.1.10:27310", "group-hq:*"]). Empty allows all targets (backward compatible default).
	AllowedTargets []string
}

// ServeSSHBastion starts a lightweight RFC 4254 `direct-tcpip` SSH jump-host server
// used for Docker E2E testing and lightweight bastion tunneling.
func ServeSSHBastion(ctx context.Context, listenAddr, username, password string) error {
	return ServeSSHBastionWithOptions(ctx, listenAddr, username, password, BastionServerOptions{})
}

type bastionConnTracker struct {
	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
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

func (t *bastionConnTracker) remove(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

func (t *bastionConnTracker) closeAll() {
	t.mu.Lock()
	t.closed = true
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

// ServeSSHBastionWithOptions starts the RFC 4254 SSH jump-host with optional target allowlisting,
// hardened handshakes, and graceful active-tunnel draining on context cancellation.
func ServeSSHBastionWithOptions(ctx context.Context, listenAddr, username, password string, opts BastionServerOptions) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate host key: %w", err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		return fmt.Errorf("create host signer: %w", err)
	}

	userBytes := []byte(username)
	passBytes := []byte(password)
	cfg := &ssh.ServerConfig{
		MaxAuthTries: 6,
		PasswordCallback: func(c ssh.ConnMetadata, pass []byte) (*ssh.Permissions, error) {
			uOK := subtle.ConstantTimeCompare([]byte(c.User()), userBytes) == 1
			pOK := subtle.ConstantTimeCompare(pass, passBytes) == 1
			if uOK && pOK {
				return nil, nil
			}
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
		if !tracker.add(rawConn) {
			continue
		}
		tracker.wg.Add(1)
		go func(nc net.Conn) {
			defer tracker.wg.Done()
			defer tracker.remove(nc)
			handleBastionConn(nc, cfg, opts.AllowedTargets, tracker)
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

func handleBastionConn(nc net.Conn, cfg *ssh.ServerConfig, allowlist []string, tracker *bastionConnTracker) {
	defer nc.Close()
	// Bound SSH handshake to 10s to defend against slowloris / unauthenticated stalled sockets.
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	sshConn, chans, reqs, err := ssh.NewServerConn(nc, cfg)
	if err != nil {
		return
	}
	_ = nc.SetDeadline(time.Time{})
	defer sshConn.Close()
	go func() {
		for req := range reqs {
			if req.WantReply {
				_ = req.Reply(true, nil)
			}
		}
	}()

	for newChan := range chans {
		if newChan.ChannelType() != "direct-tcpip" {
			_ = newChan.Reject(ssh.UnknownChannelType, "only direct-tcpip supported")
			continue
		}
		var payload struct {
			DestAddr   string
			DestPort   uint32
			OriginAddr string
			OriginPort uint32
		}
		if err := ssh.Unmarshal(newChan.ExtraData(), &payload); err != nil {
			_ = newChan.Reject(ssh.Prohibited, err.Error())
			continue
		}
		if !bastionTargetAllowed(payload.DestAddr, payload.DestPort, allowlist) {
			_ = newChan.Reject(ssh.Prohibited, "target not in bastion allowlist")
			continue
		}
		target := net.JoinHostPort(payload.DestAddr, fmt.Sprintf("%d", payload.DestPort))
		dest, err := net.DialTimeout("tcp", target, 5*time.Second)
		if err != nil {
			_ = newChan.Reject(ssh.ConnectionFailed, err.Error())
			continue
		}
		ch, chReqs, err := newChan.Accept()
		if err != nil {
			_ = dest.Close()
			continue
		}
		go ssh.DiscardRequests(chReqs)
		if tracker != nil {
			if !tracker.add(dest) {
				_ = ch.Close()
				continue
			}
			tracker.wg.Add(1)
		}
		go func(ch ssh.Channel, dest net.Conn) {
			if tracker != nil {
				defer tracker.wg.Done()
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
		}(ch, dest)
	}
}
