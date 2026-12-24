//go:build !js

package platform

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
)

// Dial connects to a service. SERVICE_ADDR_<NAME> overrides the DNS name,
// which helps when everything runs on localhost. A value without a port keeps
// the port of the call, for services with more than one.
func Dial(ctx context.Context, service string, port int) (net.Conn, error) {
	addr := net.JoinHostPort(service, strconv.Itoa(port))
	key := "SERVICE_ADDR_" + strings.ToUpper(strings.ReplaceAll(service, "-", "_"))
	if v := os.Getenv(key); v != "" {
		addr = v
		if _, _, err := net.SplitHostPort(v); err != nil {
			addr = net.JoinHostPort(v, strconv.Itoa(port))
		}
	}
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

// DialAddr is Dial for a host:port pair.
func DialAddr(ctx context.Context, addr string) (net.Conn, error) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		return nil, err
	}
	return Dial(ctx, host, port)
}

// Listen accepts connections on a port. LISTEN_HOST narrows the interface.
func Listen(port int) (net.Listener, error) {
	return net.Listen("tcp", net.JoinHostPort(os.Getenv("LISTEN_HOST"), strconv.Itoa(port)))
}
