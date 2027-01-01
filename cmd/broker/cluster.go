package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/nats-io/nats-server/v2/server"
)

// members are the brokers that keep the same streams, this one included. Each is
// a pod, and may be on a device of its own.
type members struct {
	names []string
	self  int
}

// portRoutes is the port between brokers, on the pod network and in the loopback addresses.
const portRoutes = 6222

const (
	// A connection that was cut on one side only looks open on the other. The
	// server would notice in a minute and a half. Until then it refuses the new
	// connection as a duplicate of the dead one, and no vote crosses: two members
	// that are both alive hold elections forever, each with its own vote.
	routePing     = 2 * time.Second
	routePingsOut = 2
	routeDial     = 5 * time.Second
)

// membersFromEnv reads NATS_MEMBERS, the names of every broker separated by
// commas, in the same order everywhere. It is nil when the broker is alone.
func membersFromEnv() (*members, error) {
	text := os.Getenv("NATS_MEMBERS")
	if text == "" {
		return nil, nil
	}
	m := &members{names: strings.Split(text, ",")}
	m.self = slices.Index(m.names, platform.PodName())
	if len(m.names) < 3 || m.self < 0 || len(slices.Compact(slices.Sorted(slices.Values(m.names)))) != len(m.names) {
		return nil, fmt.Errorf("NATS_MEMBERS=%q: list three or more names, each once, with %s among them", text, platform.PodName())
	}
	return m, nil
}

// address is the one of a member inside this process. Every process gives the
// same address to the same member, because servers tell each other where the
// others are.
func (m *members) address(i int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(portRoutes+i))
}

// join makes the server a member. It believes that it is on a TCP network:
// see bridge.
func (m *members) join(o *server.Options) {
	// Routes only start after the port for clients is open. Nobody uses this one.
	o.DontListen, o.Host, o.Port = false, "127.0.0.1", server.RANDOM_PORT
	// A message that asks for a copy is answered by any member that has it. Kept
	// at home, it is answered by this one or by nobody, so a program can read
	// what this device holds.
	home := &server.SubjectPermission{Deny: []string{"$JS.API.DIRECT.GET.>"}}
	o.Cluster = server.ClusterOpts{Name: "members", Host: "127.0.0.1", Port: portRoutes + m.self, NoAdvertise: true,
		PingInterval: routePing, MaxPingsOut: routePingsOut, Permissions: &server.RoutePermissions{Import: home, Export: home}}
	for i := range m.names {
		if i != m.self {
			o.Routes = append(o.Routes, &url.URL{Scheme: "nats-route", Host: m.address(i)})
		}
	}
}

// bridge connects the loopback addresses to the pod network. The server dials
// another member on 127.0.0.1, which under js/wasm is a network inside the
// process, and the bytes leave through a connection to the pod of that member.
func (m *members) bridge() error {
	in, err := platform.Listen(portRoutes)
	if err != nil {
		return err
	}
	go forward(in, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", m.address(m.self))
	})
	for i, name := range m.names {
		if i == m.self {
			continue
		}
		out, err := net.Listen("tcp", m.address(i))
		if err != nil {
			return err
		}
		go forward(out, func(ctx context.Context) (net.Conn, error) { return platform.Dial(ctx, name, portRoutes) })
	}
	return nil
}

// forward gives each connection a second half. When there is none, the one that
// dialed sees its connection end and tries again later.
func forward(l net.Listener, dial func(context.Context) (net.Conn, error)) {
	for {
		c, err := l.Accept()
		if err != nil {
			slog.Error("bridge stopped", "addr", l.Addr(), "err", err)
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), routeDial)
			defer cancel()
			other, err := dial(ctx)
			if err != nil {
				_ = c.Close()
				return
			}
			pipe(c, other)
		}()
	}
}
