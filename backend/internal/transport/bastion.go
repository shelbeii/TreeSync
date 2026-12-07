package transport

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/topology"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

const (
	defaultBastionDialTimeout       = 5 * time.Second
	defaultBastionKeepaliveTimeout  = 3 * time.Second
	defaultBastionKeepaliveInterval = 5 * time.Second
)

// BastionDialer establishes and reuses an SSH jump-host connection,
// tunneling outbound TCP connections (e.g. Branch -> Group HTTP) through the bastion.
// All TCP dials, SSH handshakes, keepalives, and direct-tcpip channel opens strictly honor ctx
// and bounded timeouts so a crashed/blackholed bastion can never hang sync goroutines.
type BastionDialer struct {
	cfg               topology.BastionConfig
	dialTimeout       time.Duration
	keepaliveTimeout  time.Duration
	keepaliveInterval time.Duration

	mu          sync.Mutex
	client      *ssh.Client
	lastAliveAt time.Time
}

// NewBastionDialer creates a jump-host SSH dialer from BastionConfig.
func NewBastionDialer(cfg topology.BastionConfig) *BastionDialer {
	if cfg.Port == 0 {
		cfg.Port = 22
	}
	return &BastionDialer{
		cfg:               cfg,
		dialTimeout:       defaultBastionDialTimeout,
		keepaliveTimeout:  defaultBastionKeepaliveTimeout,
		keepaliveInterval: defaultBastionKeepaliveInterval,
	}
}

// SetTimeouts overrides TCP/SSH dial and keepalive probe timeouts (useful for tuning or testing).
func (d *BastionDialer) SetTimeouts(dialTimeout, keepaliveTimeout time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if dialTimeout > 0 {
		d.dialTimeout = dialTimeout
	}
	if keepaliveTimeout > 0 {
		d.keepaliveTimeout = keepaliveTimeout
	}
}

// SetKeepaliveInterval overrides the minimum interval between SSH keepalive probes (default 5s).
func (d *BastionDialer) SetKeepaliveInterval(interval time.Duration) {
	d.mu.Lock()
	if interval >= 0 {
		d.keepaliveInterval = interval
	}
	d.mu.Unlock()
}

func (d *BastionDialer) buildSSHConfig(timeout time.Duration) (*ssh.ClientConfig, error) {
	var auths []ssh.AuthMethod

	if d.cfg.PrivateKeyPEM != "" {
		signer, err := ssh.ParsePrivateKey([]byte(d.cfg.PrivateKeyPEM))
		if err != nil {
			return nil, fmt.Errorf("parse bastion private_key_pem: %w", err)
		}
		auths = append(auths, ssh.PublicKeys(signer))
	} else if d.cfg.PrivateKeyPath != "" {
		keyBytes, err := os.ReadFile(d.cfg.PrivateKeyPath)
		if err != nil {
			return nil, fmt.Errorf("read bastion private_key_path: %w", err)
		}
		signer, err := ssh.ParsePrivateKey(keyBytes)
		if err != nil {
			return nil, fmt.Errorf("parse bastion private key file: %w", err)
		}
		auths = append(auths, ssh.PublicKeys(signer))
	}
	if d.cfg.Password != "" {
		auths = append(auths, ssh.Password(d.cfg.Password))
	}
	if len(auths) == 0 {
		return nil, fmt.Errorf("bastion auth requires password or private key")
	}

	var hostKeyCB ssh.HostKeyCallback
	switch {
	case strings.TrimSpace(d.cfg.HostKeyFingerprint) != "":
		expected := strings.TrimSpace(d.cfg.HostKeyFingerprint)
		hostKeyCB = func(hostname string, remote net.Addr, key ssh.PublicKey) error {
			actual := ssh.FingerprintSHA256(key)
			if actual != expected {
				return fmt.Errorf("ssh bastion %s host key fingerprint mismatch: got %s, want %s", hostname, actual, expected)
			}
			return nil
		}
	case strings.TrimSpace(d.cfg.KnownHostsPath) != "":
		cb, err := knownhosts.New(strings.TrimSpace(d.cfg.KnownHostsPath))
		if err != nil {
			return nil, fmt.Errorf("load bastion known_hosts_path %q: %w", d.cfg.KnownHostsPath, err)
		}
		hostKeyCB = cb
	default:
		log.Printf("[TreeSync Bastion] warning: host key verification not configured for %s:%d (set known_hosts_path or host_key_fingerprint for production hardening)", d.cfg.Host, d.cfg.Port)
		hostKeyCB = ssh.InsecureIgnoreHostKey()
	}

	return &ssh.ClientConfig{
		User:            d.cfg.Username,
		Auth:            auths,
		HostKeyCallback: hostKeyCB,
		Timeout:         timeout,
	}, nil
}

// checkAlive runs a deadline-bounded SSH keepalive probe so a silently dead/blackholed
// jump host can never freeze callers waiting for TCP timeout.
func checkSSHClientAlive(ctx context.Context, cli *ssh.Client, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		_, _, err := cli.SendRequest("keepalive@treesync", true, nil)
		done <- err
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Do NOT close the shared SSH client on a single caller's context cancellation!
		return ctx.Err()
	case <-timer.C:
		_ = cli.Close()
		return fmt.Errorf("ssh bastion keepalive timed out after %v", timeout)
	}
}

func (d *BastionDialer) ensureClient(ctx context.Context) (*ssh.Client, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	d.mu.Lock()
	existing := d.client
	lastAlive := d.lastAliveAt
	dialTimeout := d.dialTimeout
	kaTimeout := d.keepaliveTimeout
	kaInterval := d.keepaliveInterval
	d.mu.Unlock()

	if existing != nil {
		// Throttle synchronous keepalive probes to once every keepaliveInterval (default 5s)
		// to eliminate 1 extra SSH RTT on every single HTTP dial during high-TPS bursts!
		if kaInterval > 0 && !lastAlive.IsZero() && time.Since(lastAlive) < kaInterval {
			return existing, nil
		}
		if err := checkSSHClientAlive(ctx, existing, kaTimeout); err == nil {
			d.mu.Lock()
			if d.client == existing {
				d.lastAliveAt = time.Now()
			}
			d.mu.Unlock()
			return existing, nil
		} else if ctx.Err() != nil {
			// Single caller canceled/timed out; NEVER tear down the healthy shared SSH tunnel for sibling callers!
			return nil, ctx.Err()
		}
		d.mu.Lock()
		if d.client == existing {
			_ = d.client.Close()
			d.client = nil
			d.lastAliveAt = time.Time{}
		}
		d.mu.Unlock()
	}

	// Re-check under lock (another goroutine may have just reconnected), then dial cleanly respecting ctx.
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != nil {
		return d.client, nil
	}

	sshCfg, err := d.buildSSHConfig(dialTimeout)
	if err != nil {
		return nil, err
	}
	addr := net.JoinHostPort(d.cfg.Host, fmt.Sprintf("%d", d.cfg.Port))

	dialCtx := ctx
	var cancel context.CancelFunc
	if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > dialTimeout {
		dialCtx, cancel = context.WithTimeout(ctx, dialTimeout)
		defer cancel()
	}

	rawConn, err := (&net.Dialer{Timeout: dialTimeout, KeepAlive: 15 * time.Second}).DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial ssh bastion %s: %w", addr, err)
	}

	// Bound the SSH protocol handshake using rawConn deadline so a silent blackhole cannot stall handshake.
	hsDeadline := time.Now().Add(dialTimeout)
	if dl, hasDL := dialCtx.Deadline(); hasDL && dl.Before(hsDeadline) {
		hsDeadline = dl
	}
	_ = rawConn.SetDeadline(hsDeadline)

	c, chans, reqs, err := ssh.NewClientConn(rawConn, addr, sshCfg)
	if err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("ssh handshake bastion %s: %w", addr, err)
	}
	_ = rawConn.SetDeadline(time.Time{})

	cli := ssh.NewClient(c, chans, reqs)
	d.client = cli
	d.lastAliveAt = time.Now()
	return cli, nil
}

// DialContext opens a context-bounded tunneled TCP connection through the SSH bastion to targetAddr.
func (d *BastionDialer) DialContext(ctx context.Context, network, targetAddr string) (net.Conn, error) {
	cli, err := d.ensureClient(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := cli.DialContext(ctx, network, targetAddr)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		// Do NOT tear down the healthy shared SSH jump connection if the bastion itself rejected the target
		// (e.g. target connection refused or bastion allowlist prohibited -> *ssh.OpenChannelError).
		var openChErr *ssh.OpenChannelError
		if errors.As(err, &openChErr) {
			return nil, err
		}
		// Reset client once and retry in case tunnel went stale
		d.mu.Lock()
		if d.client == cli {
			_ = d.client.Close()
			d.client = nil
			d.lastAliveAt = time.Time{}
		}
		d.mu.Unlock()

		cli, err = d.ensureClient(ctx)
		if err != nil {
			return nil, err
		}
		return cli.DialContext(ctx, network, targetAddr)
	}
	return conn, nil
}

// Close closes the underlying SSH jump-host connection.
func (d *BastionDialer) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != nil {
		err := d.client.Close()
		d.client = nil
		d.lastAliveAt = time.Time{}
		return err
	}
	return nil
}
