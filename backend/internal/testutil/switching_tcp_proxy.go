package testutil

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// SwitchingTCPProxy provides one local endpoint whose upstream can be
// replaced while terminating the old clients, as in a database failover.
type SwitchingTCPProxy struct {
	listener net.Listener
	mu       sync.Mutex
	dest     string
	clients  map[net.Conn]struct{}
}

func StartSwitchingTCPProxy(t *testing.T, dest string) *SwitchingTCPProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &SwitchingTCPProxy{listener: listener, dest: dest, clients: make(map[net.Conn]struct{})}
	t.Cleanup(func() {
		_ = listener.Close()
		p.SwitchTo("")
	})
	go p.accept()
	return p
}

func (p *SwitchingTCPProxy) Addr() string { return p.listener.Addr().String() }

func (p *SwitchingTCPProxy) SwitchTo(dest string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dest = dest
	for conn := range p.clients {
		_ = conn.Close()
	}
}

func (p *SwitchingTCPProxy) accept() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		dest := p.dest
		p.clients[conn] = struct{}{}
		p.mu.Unlock()
		go p.relay(conn, dest)
	}
}

func (p *SwitchingTCPProxy) relay(conn net.Conn, dest string) {
	defer func() {
		_ = conn.Close()
		p.mu.Lock()
		delete(p.clients, conn)
		p.mu.Unlock()
	}()
	if dest == "" {
		return
	}
	upstream, err := net.DialTimeout("tcp", dest, 3*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()
	go func() {
		_, _ = io.Copy(upstream, conn)
		_ = upstream.Close()
	}()
	_, _ = io.Copy(conn, upstream)
}
