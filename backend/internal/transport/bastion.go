package transport

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/topology"
	"golang.org/x/crypto/ssh"
)

// BastionDialer establishes and reuses an SSH jump-host connection,
// tunneling outbound TCP connections (e.g. Branch -> Group HTTP) through the bastion.
type BastionDialer struct {
	cfg    topology.BastionConfig
	mu     sync.Mutex
	client *ssh.Client
}

// NewBastionDialer creates a jump-host SSH dialer from BastionConfig.
func NewBastionDialer(cfg topology.BastionConfig) *BastionDialer {
	if cfg.Port == 0 {
		cfg.Port = 22
	}
	return &BastionDialer{cfg: cfg}
}

func (d *BastionDialer) buildSSHConfig() (*ssh.ClientConfig, error) {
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

	return &ssh.ClientConfig{
		User:            d.cfg.Username,
		Auth:            auths,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // Production deployments can inject known_hosts callback
		Timeout:         10 * time.Second,
	}, nil
}

func (d *BastionDialer) ensureClient() (*ssh.Client, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.client != nil {
		// Lightweight keepalive check
		_, _, err := d.client.SendRequest("keepalive@treesync", true, nil)
		if err == nil {
			return d.client, nil
		}
		_ = d.client.Close()
		d.client = nil
	}

	sshCfg, err := d.buildSSHConfig()
	if err != nil {
		return nil, err
	}
	addr := net.JoinHostPort(d.cfg.Host, fmt.Sprintf("%d", d.cfg.Port))
	cli, err := ssh.Dial("tcp", addr, sshCfg)
	if err != nil {
		return nil, fmt.Errorf("dial ssh bastion %s: %w", addr, err)
	}
	d.client = cli
	return cli, nil
}

// DialContext opens a tunneled TCP connection through the SSH bastion to targetAddr.
func (d *BastionDialer) DialContext(_ context.Context, network, targetAddr string) (net.Conn, error) {
	cli, err := d.ensureClient()
	if err != nil {
		return nil, err
	}
	conn, err := cli.Dial(network, targetAddr)
	if err != nil {
		// Reset client once and retry in case tunnel went stale
		d.mu.Lock()
		if d.client == cli {
			_ = d.client.Close()
			d.client = nil
		}
		d.mu.Unlock()

		cli, err = d.ensureClient()
		if err != nil {
			return nil, err
		}
		return cli.Dial(network, targetAddr)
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
		return err
	}
	return nil
}
