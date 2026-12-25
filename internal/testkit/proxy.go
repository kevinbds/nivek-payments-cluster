//go:build !js

package testkit

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
)

// Proxy is a network that can fail between a client and a server.
type Proxy struct {
	Addr string

	target string
	lossy  atomic.Bool

	mu    sync.Mutex
	down  bool
	conns map[net.Conn]struct{}
}

// NewProxy forwards connections to target until the test ends.
func NewProxy(t testing.TB, target string) *Proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{Addr: ln.Addr().String(), target: target, conns: map[net.Conn]struct{}{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); p.Cut() })
	return p
}

// Lose drops every byte while it is on. The connections stay open, as when a
// firewall forgets them.
func (p *Proxy) Lose(on bool) { p.lossy.Store(on) }

// Cut closes every connection and refuses new ones until Mend.
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for c := range p.conns {
		_ = c.Close()
	}
}

// Mend accepts connections again.
func (p *Proxy) Mend() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}

func (p *Proxy) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	if p.down {
		p.mu.Unlock()
		return
	}
	p.conns[client], p.conns[server] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.conns, client)
		delete(p.conns, server)
	}()
	ended := make(chan struct{}, 2)
	forward := func(to, from net.Conn) { _, _ = io.Copy(pipe{p, to}, from); ended <- struct{}{} }
	go forward(server, client)
	go forward(client, server)
	<-ended
}

type pipe struct {
	*Proxy
	to net.Conn
}

func (p pipe) Write(b []byte) (int, error) {
	if p.lossy.Load() {
		return len(b), nil
	}
	return p.to.Write(b)
}
