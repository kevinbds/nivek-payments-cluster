//go:build js && wasm

package platform

import (
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"syscall/js"
	"testing"
	"time"
)

// peer is the kernel side of a connection. What the test makes it do arrives
// in the program the way the runtime delivers it: from JavaScript.
type peer struct {
	js                        js.Value
	ondata, oncredit, onclose js.Value
	arrived                   chan int // size of each chunk
	messages                  int
}

func connect(t *testing.T) (*peer, net.Conn) {
	p := &peer{js: js.Global().Get("Object").New(), arrived: make(chan int, 1<<16)}
	set := func(name string, f func(a []js.Value)) {
		fn := js.FuncOf(func(_ js.Value, a []js.Value) any { f(a); return nil })
		t.Cleanup(fn.Release)
		p.js.Set(name, fn)
	}
	set("bind", func(a []js.Value) { p.ondata, p.oncredit, p.onclose = a[0], a[1], a[2] })
	set("send", func(a []js.Value) { p.messages++; p.arrived <- a[0].Get("byteLength").Int() })
	set("credit", func([]js.Value) {})
	set("closeWrite", func([]js.Value) {})
	set("close", func([]js.Value) {})
	c := newConn(p.js, "peer:1")
	_ = c.SetDeadline(time.Now().Add(5 * time.Second)) // a test that waits for ever must fail
	return p, c
}

func (p *peer) data(n int) { p.ondata.Invoke(js.Global().Get("Uint8Array").New(n)) }

func TestReadKeepsTheFirstEnd(t *testing.T) {
	for _, tc := range []struct {
		name   string
		resets []bool
		want   error
	}{
		{"end", []bool{false}, io.EOF},
		{"reset", []bool{true}, syscall.ECONNRESET},
		{"end, then reset", []bool{false, true}, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, c := connect(t)
			p.data(3)
			for _, reset := range tc.resets {
				p.onclose.Invoke(reset)
			}
			b := make([]byte, 10)
			if n, err := c.Read(b); n != 3 || err != nil {
				t.Fatalf("the data before the end: %d, %v", n, err)
			}
			for range 2 {
				if _, err := c.Read(b); !errors.Is(err, tc.want) {
					t.Fatalf("read: %v, want %v", err, tc.want)
				}
			}
			_, err := c.Write(b)
			if reset := tc.resets[len(tc.resets)-1]; reset != errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("write: %v", err)
			}
		})
	}
}

func TestReadIgnoresEmptyChunks(t *testing.T) {
	p, c := connect(t)
	p.data(0)
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	if n, err := c.Read(make([]byte, 10)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read: %d, %v", n, err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	p.data(0)
	p.data(4)
	if n, err := c.Read(make([]byte, 10)); n != 4 || err != nil {
		t.Fatalf("read: %d, %v", n, err)
	}
}

// A slow reader takes its chunks in pieces and gives credit for each one. If the
// writer filled every gap at once, the pieces would become the next chunks, and
// a long transfer would end in chunks of a few bytes.
func TestWritesDoNotShrink(t *testing.T) {
	const write, writes = 60_000, 300
	p, c := connect(t)
	done := make(chan error, 1)
	go func() {
		for range writes {
			if _, err := c.Write(make([]byte, write)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for chunks := []int(nil); ; {
		select {
		case n := <-p.arrived:
			chunks = append(chunks, n)
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			if p.messages > 2*writes {
				t.Fatalf("%d writes of %d bytes became %d messages", writes, write, p.messages)
			}
			return
		case <-time.After(time.Millisecond): // The writer waits for room.
			if len(chunks) == 0 {
				continue
			}
			n := min(chunks[0], 32<<10)
			if chunks[0] -= n; chunks[0] == 0 {
				chunks = chunks[1:]
			}
			p.oncredit.Invoke(n)
		}
	}
}

func TestSmallWritesFillTheWindow(t *testing.T) {
	p, c := connect(t)
	small := make([]byte, 1000)
	for i := range window / len(small) {
		if _, err := c.Write(small); err != nil {
			t.Fatalf("write %d waits while there is room: %v", i, err)
		}
	}
	_ = c.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
	if _, err := c.Write(small); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a write into a full window: %v", err)
	}
	p.oncredit.Invoke(len(small))
	_ = c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write(small); err != nil {
		t.Fatalf("a small write must not wait for more room than it needs: %v", err)
	}
}
