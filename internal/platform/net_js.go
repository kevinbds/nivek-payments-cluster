//go:build js && wasm

package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"syscall/js"
	"time"
)

// window is how many bytes a sender may have in flight before it blocks.
// MessagePort has no backpressure, so the receiver returns credit as it reads.
const window = 1 << 20

type addr string

func (a addr) Network() string { return "pod" }
func (a addr) String() string  { return string(a) }

// Dial asks the kernel for a connection to a ready pod of the service.
func Dial(ctx context.Context, service string, port int) (net.Conn, error) {
	type result struct {
		conn js.Value
		err  error
	}
	done := make(chan result, 1)
	var ok, fail js.Func
	ok = js.FuncOf(func(_ js.Value, a []js.Value) any {
		done <- result{conn: a[0]}
		return nil
	})
	fail = js.FuncOf(func(_ js.Value, a []js.Value) any {
		done <- result{err: dialError(service, port, a[0])}
		return nil
	})
	js.Global().Get("podnet").Call("dial", service, port).Call("then", ok, fail)
	release := func() { ok.Release(); fail.Release() }
	select {
	case r := <-done:
		release()
		if r.err != nil {
			return nil, r.err
		}
		return newConn(r.conn, addr(net.JoinHostPort(service, strconv.Itoa(port)))), nil
	case <-ctx.Done():
		// The kernel may still answer: close whatever arrives late.
		go func() {
			if r := <-done; r.err == nil {
				r.conn.Call("close")
			}
			release()
		}()
		return nil, ctx.Err()
	}
}

func dialError(service string, port int, reason js.Value) error {
	msg := "unreachable"
	if reason.Type() == js.TypeObject && reason.Get("message").Type() == js.TypeString {
		msg = reason.Get("message").String()
	}
	return &net.OpError{Op: "dial", Net: "pod", Addr: addr(net.JoinHostPort(service, strconv.Itoa(port))),
		Err: fmt.Errorf("%w: %s", syscall.ECONNREFUSED, msg)}
}

// DialAddr is Dial for a host:port pair.
func DialAddr(ctx context.Context, hostport string) (net.Conn, error) {
	host, p, err := net.SplitHostPort(hostport)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		return nil, err
	}
	return Dial(ctx, host, port)
}

type listener struct {
	port  int
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
	fn    js.Func
}

// Listen registers this pod as the server of a port.
func Listen(port int) (net.Listener, error) {
	l := &listener{port: port, conns: make(chan net.Conn, 128), done: make(chan struct{})}
	l.fn = js.FuncOf(func(_ js.Value, a []js.Value) any {
		c := newConn(a[0], addr(a[1].String()))
		select {
		case l.conns <- c:
		default:
			// Accept queue is full: refuse instead of growing without limit.
			_ = c.Close()
		}
		return nil
	})
	if err := js.Global().Get("podnet").Call("listen", port, l.fn); err.Type() == js.TypeString {
		l.fn.Release()
		return nil, &net.OpError{Op: "listen", Net: "pod", Addr: l.Addr(), Err: errors.New(err.String())}
	}
	return l, nil
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.once.Do(func() {
		close(l.done)
		js.Global().Get("podnet").Call("unlisten", l.port)
		l.fn.Release()
		// Nobody will accept these, and their peers think they are connected.
		for {
			select {
			case c := <-l.conns:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return nil
}

func (l *listener) Addr() net.Addr { return addr(net.JoinHostPort(PodName(), strconv.Itoa(l.port))) }

// conn is a net.Conn over one kernel connection.
type conn struct {
	js     js.Value
	remote addr

	mu       sync.Mutex
	cond     *sync.Cond
	in       [][]byte // chunks not read yet
	inflight int      // bytes sent and not credited back
	ended    error    // what Read returns after the last chunk: the first of EOF or ECONNRESET
	reset    bool     // the peer died, or closed without reading everything
	finished bool     // CloseWrite was called
	closed   bool
	rd, wd   deadline

	ondata, oncredit, onclose js.Func
}

type deadline struct {
	at    time.Time
	timer *time.Timer
}

func (d *deadline) passed() bool { return !d.at.IsZero() && !time.Now().Before(d.at) }

func newConn(v js.Value, remote addr) *conn {
	c := &conn{js: v, remote: remote}
	c.cond = sync.NewCond(&c.mu)
	c.ondata = js.FuncOf(func(_ js.Value, a []js.Value) any {
		n := a[0].Get("byteLength").Int()
		if n == 0 {
			return nil // Read would return 0 bytes and no error.
		}
		b := make([]byte, n)
		js.CopyBytesToGo(b, a[0])
		c.update(func() { c.in = append(c.in, b) })
		return nil
	})
	c.oncredit = js.FuncOf(func(_ js.Value, a []js.Value) any {
		n := a[0].Int()
		c.update(func() { c.inflight -= n })
		return nil
	})
	c.onclose = js.FuncOf(func(_ js.Value, a []js.Value) any {
		reset := len(a) > 0 && a[0].Truthy()
		c.update(func() {
			c.reset = c.reset || reset
			switch {
			case c.ended != nil:
				// A reset after a clean end only matters to writers.
			case reset:
				c.ended = syscall.ECONNRESET
			default:
				c.ended = io.EOF
			}
		})
		return nil
	})
	v.Call("bind", c.ondata, c.oncredit, c.onclose)
	return c
}

func (c *conn) update(f func()) {
	c.mu.Lock()
	f()
	c.mu.Unlock()
	c.cond.Broadcast()
}

func (c *conn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.in) == 0 {
		switch {
		case c.closed:
			return 0, net.ErrClosed
		case c.ended != nil:
			return 0, c.ended
		case c.rd.passed():
			return 0, os.ErrDeadlineExceeded
		}
		c.cond.Wait()
	}
	n := copy(b, c.in[0])
	if n == len(c.in[0]) {
		c.in[0] = nil
		c.in = c.in[1:]
	} else {
		c.in[0] = c.in[0][n:]
	}
	c.js.Call("credit", n)
	return n, nil
}

func (c *conn) Write(b []byte) (int, error) {
	sent := 0
	for len(b) > 0 {
		n, err := c.reserve(len(b))
		if err != nil {
			return sent, err
		}
		chunk := js.Global().Get("Uint8Array").New(n)
		js.CopyBytesToJS(chunk, b[:n])
		c.js.Call("send", chunk)
		b, sent = b[n:], sent+n
	}
	return sent, nil
}

// reserve waits for room in the window and returns how much can go now.
func (c *conn) reserve(want int) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		switch {
		case c.closed:
			return 0, net.ErrClosed
		case c.reset:
			return 0, syscall.ECONNRESET
		case c.finished:
			return 0, syscall.EPIPE
		case c.wd.passed():
			return 0, os.ErrDeadlineExceeded
		}
		// Filling every gap at once would cut the data in the size of the last
		// credit, and the pieces would never grow again.
		if room := window - c.inflight; room >= min(want, window/16) {
			n := min(want, room)
			c.inflight += n
			return n, nil
		}
		c.cond.Wait()
	}
}

// CloseWrite tells the peer that no more data comes. Reading continues, as in
// net.TCPConn. net/http uses it to end a response without losing its tail.
func (c *conn) CloseWrite() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	if !c.finished {
		c.finished = true
		c.js.Call("closeWrite")
		c.cond.Broadcast()
	}
	return nil
}

func (c *conn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.in = nil
	for _, d := range []*deadline{&c.rd, &c.wd} {
		if d.timer != nil {
			d.timer.Stop()
		}
	}
	c.mu.Unlock()
	c.cond.Broadcast()
	// After close the kernel object never calls back, so the functions can go.
	c.js.Call("close")
	c.ondata.Release()
	c.oncredit.Release()
	c.onclose.Release()
	return nil
}

func (c *conn) LocalAddr() net.Addr  { return addr(PodName()) }
func (c *conn) RemoteAddr() net.Addr { return c.remote }

func (c *conn) SetDeadline(t time.Time) error {
	_ = c.SetReadDeadline(t)
	return c.SetWriteDeadline(t)
}
func (c *conn) SetReadDeadline(t time.Time) error  { c.setDeadline(&c.rd, t); return nil }
func (c *conn) SetWriteDeadline(t time.Time) error { c.setDeadline(&c.wd, t); return nil }

func (c *conn) setDeadline(d *deadline, t time.Time) {
	c.mu.Lock()
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	d.at = t
	if !t.IsZero() {
		// Waking under the lock avoids a missed deadline between check and wait.
		d.timer = time.AfterFunc(time.Until(t), func() { c.update(func() {}) })
	}
	c.mu.Unlock()
	c.cond.Broadcast()
}
