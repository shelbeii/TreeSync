package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	defaultBastionKeepaliveTimeout  = 2 * time.Second // Must stay < 2.5s Health timeout so blackholed bastions self-heal
	defaultBastionKeepaliveInterval = 5 * time.Second
	maxBastionPrivateKeyFileBytes   = 64 * 1024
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
	closed      bool
	closeCtx    context.Context
	closeCancel context.CancelFunc
	client      *ssh.Client
	lastAliveAt time.Time
	kaFlight    *bastionKeepaliveFlight
	dialFlight  *bastionDialFlight
}

type bastionKeepaliveFlight struct {
	done chan struct{}
	err  error
}

type bastionDialFlight struct {
	done   chan struct{}
	client *ssh.Client
	err    error
}

// NewBastionDialer creates a jump-host SSH dialer from BastionConfig.
func NewBastionDialer(cfg topology.BastionConfig) *BastionDialer {
	if cfg.Port == 0 {
		cfg.Port = 22
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &BastionDialer{
		cfg:               cfg,
		dialTimeout:       defaultBastionDialTimeout,
		keepaliveTimeout:  defaultBastionKeepaliveTimeout,
		keepaliveInterval: defaultBastionKeepaliveInterval,
		closeCtx:          closeCtx,
		closeCancel:       closeCancel,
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
		fi, err := os.Stat(d.cfg.PrivateKeyPath)
		if err != nil {
			return nil, fmt.Errorf("stat bastion private_key_path: %w", err)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("bastion private_key_path must be a regular file")
		}
		if fi.Size() > maxBastionPrivateKeyFileBytes {
			return nil, fmt.Errorf("bastion private_key_path exceeds %d bytes", maxBastionPrivateKeyFileBytes)
		}
		f, err := os.Open(d.cfg.PrivateKeyPath)
		if err != nil {
			return nil, fmt.Errorf("open bastion private_key_path: %w", err)
		}
		keyBytes, readErr := io.ReadAll(io.LimitReader(f, maxBastionPrivateKeyFileBytes+1))
		_ = f.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read bastion private_key_path: %w", readErr)
		}
		if len(keyBytes) > maxBastionPrivateKeyFileBytes {
			return nil, fmt.Errorf("bastion private_key_path exceeds %d bytes", maxBastionPrivateKeyFileBytes)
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

// checkAliveShared runs a singleflight deadline-bounded SSH keepalive probe so ALL concurrent callers
// observe the exact probe error (never receiving a zero-value nil from a closed error channel!)
// and a silently blackholed jump host self-heals.
func (d *BastionDialer) checkAliveShared(ctx context.Context, cli *ssh.Client, timeout time.Duration) error {
	d.mu.Lock()
	flight := d.kaFlight
	if flight == nil {
		flight = &bastionKeepaliveFlight{done: make(chan struct{})}
		d.kaFlight = flight
		go func(target *ssh.Client, fl *bastionKeepaliveFlight) {
			done := make(chan error, 1)
			go func() {
				_, _, err := target.SendRequest("keepalive@treesync", true, nil)
				done <- err
			}()
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			var err error
			select {
			case err = <-done:
			case <-timer.C:
				_ = target.Close()
				err = fmt.Errorf("ssh bastion keepalive timed out after %v", timeout)
			}
			d.mu.Lock()
			if err == nil && d.client == target {
				d.lastAliveAt = time.Now()
			} else if err != nil && d.client == target {
				_ = d.client.Close()
				d.client = nil
				d.lastAliveAt = time.Time{}
			}
			if d.kaFlight == fl {
				d.kaFlight = nil
			}
			fl.err = err
			close(fl.done)
			d.mu.Unlock()
		}(cli, flight)
	}
	d.mu.Unlock()

	select {
	case <-flight.done:
		return flight.err
	case <-ctx.Done():
		// Do NOT close the shared SSH client on a single caller's context cancellation!
		return ctx.Err()
	}
}

func (d *BastionDialer) ensureClient(ctx context.Context) (*ssh.Client, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, net.ErrClosed
	}
	existing := d.client
	lastAlive := d.lastAliveAt
	dialTimeout := d.dialTimeout
	kaTimeout := d.keepaliveTimeout
	kaInterval := d.keepaliveInterval
	closeCtx := d.closeCtx
	d.mu.Unlock()

	if existing != nil {
		// Throttle synchronous keepalive probes to once every keepaliveInterval (default 5s)
		// to eliminate 1 extra SSH RTT on every single HTTP dial during high-TPS bursts!
		if kaInterval > 0 && !lastAlive.IsZero() && time.Since(lastAlive) < kaInterval {
			return existing, nil
		}
		if err := d.checkAliveShared(ctx, existing, kaTimeout); err == nil {
			return existing, nil
		} else if ctx.Err() != nil {
			// Single caller canceled/timed out; NEVER tear down the healthy shared SSH tunnel for sibling callers!
			return nil, ctx.Err()
		}
	}

	// Singleflight reconnect without holding d.mu across slow network TCP dial + SSH handshake!
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, net.ErrClosed
	}
	if d.client != nil {
		cli := d.client
		d.mu.Unlock()
		return cli, nil
	}
	if flight := d.dialFlight; flight != nil {
		d.mu.Unlock()
		select {
		case <-flight.done:
			return flight.client, flight.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	flight := &bastionDialFlight{done: make(chan struct{})}
	d.dialFlight = flight
	d.mu.Unlock()

	go func(fl *bastionDialFlight, parentCtx context.Context, timeout time.Duration) {
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		dialCtx, cancel := context.WithTimeout(parentCtx, timeout)
		cli, err := d.dialNewClient(dialCtx, timeout)
		cancel()

		d.mu.Lock()
		if err == nil {
			if d.closed {
				_ = cli.Close()
				cli = nil
				err = net.ErrClosed
			} else if d.client != nil {
				_ = cli.Close()
				cli = d.client
			} else {
				d.client = cli
				d.lastAliveAt = time.Now()
			}
		}
		fl.client = cli
		fl.err = err
		if d.dialFlight == fl {
			d.dialFlight = nil
		}
		close(fl.done)
		d.mu.Unlock()
	}(flight, closeCtx, dialTimeout)

	select {
	case <-flight.done:
		return flight.client, flight.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (d *BastionDialer) dialNewClient(dialCtx context.Context, dialTimeout time.Duration) (*ssh.Client, error) {
	sshCfg, err := d.buildSSHConfig(dialTimeout)
	if err != nil {
		return nil, err
	}
	addr := net.JoinHostPort(d.cfg.Host, fmt.Sprintf("%d", d.cfg.Port))

	rawConn, err := (&net.Dialer{Timeout: dialTimeout, KeepAlive: 15 * time.Second}).DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial ssh bastion %s: %w", addr, err)
	}

	// Bound the SSH protocol handshake using BOTH deadline and context cancellation.
	hsDeadline := time.Now().Add(dialTimeout)
	if dl, hasDL := dialCtx.Deadline(); hasDL && dl.Before(hsDeadline) {
		hsDeadline = dl
	}
	_ = rawConn.SetDeadline(hsDeadline)
	stopCancel := context.AfterFunc(dialCtx, func() { _ = rawConn.Close() })

	c, chans, reqs, err := ssh.NewClientConn(rawConn, addr, sshCfg)
	if !stopCancel() {
		if c != nil {
			_ = c.Close()
		}
		_ = rawConn.Close()
		if err != nil {
			return nil, fmt.Errorf("ssh handshake bastion %s: %w", addr, err)
		}
		return nil, fmt.Errorf("ssh handshake bastion %s cancelled: %w", addr, dialCtx.Err())
	}
	if err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("ssh handshake bastion %s: %w", addr, err)
	}
	_ = rawConn.SetDeadline(time.Time{})

	return ssh.NewClient(c, chans, reqs), nil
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
			// On deadline expiry, clear lastAliveAt so the next caller probes tunnel liveness immediately
			// instead of blindly reusing a silently blackholed SSH connection for up to 5s!
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				d.mu.Lock()
				if d.client == cli {
					d.lastAliveAt = time.Time{}
				}
				d.mu.Unlock()
			}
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

// Close closes the underlying SSH jump-host connection and cancels any in-flight handshake.
func (d *BastionDialer) Close() error {
	d.mu.Lock()
	d.closed = true
	cancel := d.closeCancel
	cli := d.client
	d.client = nil
	d.lastAliveAt = time.Time{}
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if cli != nil {
		return cli.Close()
	}
	return nil
}
