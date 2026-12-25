package process

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// proxy is a service: an address that sends each connection to the next ready
// pod. Without pods it does not listen, so a client is refused at once.
type proxy struct {
	ip string

	mu        sync.Mutex
	pods      []string
	next      int
	listeners map[int]net.Listener
	conns     map[net.Conn]bool
	closed    bool
	wg        sync.WaitGroup
}

func newProxy(ip string) *proxy {
	return &proxy{ip: ip, listeners: map[int]net.Listener{}, conns: map[net.Conn]bool{}}
}

func (s *proxy) set(ports []int, pods []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pods = pods
	if len(pods) == 0 {
		ports = nil
	}
	for port, l := range s.listeners {
		if !slices.Contains(ports, port) {
			_ = l.Close()
			delete(s.listeners, port)
		}
	}
	for _, port := range ports {
		if s.listeners[port] != nil {
			continue
		}
		l, err := net.Listen("tcp", net.JoinHostPort(s.ip, strconv.Itoa(port)))
		if err != nil {
			return err
		}
		s.listeners[port] = l
		s.wg.Go(func() { s.serve(l, port) })
	}
	return nil
}

func (s *proxy) close() {
	_ = s.set(nil, nil)
	s.mu.Lock()
	s.closed = true
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *proxy) serve(l net.Listener, port int) {
	for {
		c, err := l.Accept()
		if err != nil {
			return // closed by set
		}
		s.wg.Go(func() { s.forward(c, port) })
	}
}

// dial tries each pod once: one may have died a moment ago.
func (s *proxy) dial(ctx context.Context, port int) (net.Conn, error) {
	s.mu.Lock()
	pods, first := s.pods, s.next
	s.next++
	s.mu.Unlock()
	err := error(syscall.ECONNREFUSED)
	for i := range pods {
		var d net.Dialer
		var c net.Conn
		if c, err = d.DialContext(ctx, "tcp", net.JoinHostPort(pods[(first+i)%len(pods)], strconv.Itoa(port))); err == nil {
			return c, nil
		}
	}
	return nil, fmt.Errorf("no ready pod: %w", err)
}

func (s *proxy) forward(client net.Conn, port int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	pod, err := s.dial(ctx, port)
	cancel()
	if err != nil {
		_ = client.Close()
		return
	}
	s.mu.Lock()
	closed := s.closed
	if !closed {
		s.conns[client], s.conns[pod] = true, true
	}
	s.mu.Unlock()
	if closed { // while this was dialing, so nobody else would end them
		_ = client.Close()
		_ = pod.Close()
		return
	}
	var both sync.WaitGroup
	both.Go(func() { oneWay(pod, client) })
	both.Go(func() { oneWay(client, pod) })
	both.Wait()
	s.mu.Lock()
	delete(s.conns, client)
	delete(s.conns, pod)
	s.mu.Unlock()
	_ = client.Close()
	_ = pod.Close()
}

// oneWay copies until the source ends, and passes on the way it ended: a half
// close, or a reset that must not look like a complete answer.
func oneWay(dst, src net.Conn) {
	if _, err := io.Copy(dst, src); err != nil {
		if c, ok := dst.(*net.TCPConn); ok {
			_ = c.SetLinger(0)
		}
		_ = dst.Close()
		_ = src.Close()
		return
	}
	if c, ok := dst.(*net.TCPConn); ok {
		_ = c.CloseWrite()
	}
}
