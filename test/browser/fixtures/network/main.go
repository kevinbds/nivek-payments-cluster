// Command network checks internal/platform over real pods. "serve" answers on
// one port per behaviour; every other command is a client that exits with 1 when
// something is not as net.Conn promises.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// Ports of the server, one per behaviour.
const (
	portHTTP = 8080
	portEcho = 7
	portSink = 9  // reads to the end, then answers with the hash
	portMute = 10 // accepts and never reads or writes
	portHalf = 11 // reads one request, sends a lot, closes
	portLast = 12 // sends almost a window in small pieces, for a test that kills this pod
)

const size = 5<<20 + 12345 // several windows, and not a multiple of anything

var commands = map[string]func() error{
	"serve": serve, "echo": echo, "half-close": halfClose, "read-deadline": readDeadline,
	"write-deadline": writeDeadline, "refused": refused, "peer-killed": peerKilled, "peer-closed": peerClosed, "listener-closed": listenerClosed, "exit": exitWithOpenConn,
	"last-words": lastWords, "freeze": freeze, "dial-frozen": dialFrozen, "stop": stop,
}

func main() {
	log.SetFlags(0)
	if err := commands[os.Args[1]](); err != nil {
		log.Fatal(os.Args[1], ": ", err)
	}
}

func serve() error {
	for port, handle := range map[int]func(net.Conn){
		portEcho: func(c net.Conn) { _, _ = io.Copy(c, c) },
		portSink: func(c net.Conn) {
			h := sha256.New()
			n, err := io.Copy(h, c)
			if err == nil {
				_, _ = fmt.Fprintf(c, "%d %x", n, h.Sum(nil))
			}
		},
		portMute: func(net.Conn) { select {} },
		portHalf: func(c net.Conn) { _, _ = c.Read(make([]byte, 1)); _, _ = c.Write(payload(3 << 20)) },
		portLast: func(c net.Conn) {
			for b := payload(lastSize); len(b) > 0; b = b[lastPiece:] {
				_, _ = c.Write(b[:lastPiece])
			}
			fmt.Println("sent my last words")
			select {}
		},
	} {
		ln, err := platform.Listen(port)
		if err != nil {
			return err
		}
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() { handle(c); _ = c.Close() }()
			}
		}()
	}
	if _, err := platform.Listen(portEcho); err == nil {
		return errors.New("the same port was taken twice")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /name", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, platform.PodName()) })
	mux.HandleFunc("POST /echo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type", r.Header.Get("Content-Type"))
		_ = http.NewResponseController(w).EnableFullDuplex()
		_, _ = io.Copy(w, r.Body)
	})
	mux.HandleFunc("POST /refuse", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "too much", http.StatusRequestEntityTooLarge)
	})
	mux.HandleFunc("GET /bytes", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(payload(size)) })
	mux.HandleFunc("GET /cut", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, "short")
		panic(http.ErrAbortHandler)
	})
	gone := make(chan string, 1)
	mux.HandleFunc("GET /wait", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done(); gone <- "client left" })
	mux.HandleFunc("GET /gone", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, <-gone) })
	ln, err := platform.Listen(portHTTP)
	if err != nil {
		return err
	}
	ctx, cancel := platform.StopContext(context.Background())
	defer cancel()
	srv := &http.Server{Handler: mux}
	context.AfterFunc(ctx, func() { _ = srv.Close() })
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func dial(port int) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return platform.Dial(ctx, "peer", port)
}

// echo needs both directions to move at once: neither fits in the window.
func echo() error {
	c, err := dial(portEcho)
	if err != nil {
		return err
	}
	defer c.Close()
	sent := payload(size)
	go func() { _, _ = c.Write(sent) }()
	got := make([]byte, size)
	if _, err := io.ReadFull(c, got); err != nil {
		return err
	}
	if !bytes.Equal(got, sent) {
		return errors.New("the bytes changed on the way")
	}
	return nil
}

// halfClose sends everything, says it finished, and still reads the answer.
func halfClose() error {
	c, err := dial(portSink)
	if err != nil {
		return err
	}
	defer c.Close()
	sent := payload(size)
	if _, err := c.Write(sent); err != nil {
		return err
	}
	if err := c.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		return err
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, syscall.EPIPE) {
		return fmt.Errorf("write after CloseWrite: %v", err)
	}
	got, err := io.ReadAll(c)
	if err != nil {
		return err
	}
	if want := fmt.Sprintf("%d %x", size, sha256.Sum256(sent)); string(got) != want {
		return fmt.Errorf("got %q, want %q", got, want)
	}
	return nil
}

func readDeadline() error {
	c, err := dial(portEcho)
	if err != nil {
		return err
	}
	defer c.Close()
	start := time.Now()
	_ = c.SetReadDeadline(start.Add(50 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		return fmt.Errorf("read past the deadline: %v", err)
	}
	if d := time.Since(start); d < 50*time.Millisecond {
		return fmt.Errorf("the deadline came %v early", 50*time.Millisecond-d)
	}
	// The connection survives, as in TCP.
	_ = c.SetReadDeadline(time.Time{})
	if _, err := c.Write([]byte("a")); err != nil {
		return err
	}
	_, err = io.ReadFull(c, make([]byte, 1))
	return err
}

// writeDeadline fills the window of a peer that never reads.
func writeDeadline() error {
	c, err := dial(portMute)
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	n, err := c.Write(make([]byte, size))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		return fmt.Errorf("wrote %d bytes to a peer that does not read: %v", n, err)
	}
	if n != 1<<20 {
		return fmt.Errorf("%d bytes were in flight, want exactly one window", n)
	}
	return nil
}

func refused() error {
	if _, err := dial(12345); !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("port without a listener: %v", err)
	}
	if _, err := platform.Dial(context.Background(), "nobody", 80); !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("service without pods: %v", err)
	}
	return nil
}

// peerKilled blocks one reader and one writer and prints a line; the test kills
// the peer then. Both must wake up.
func peerKilled() error {
	r, err := dial(portEcho)
	if err != nil {
		return err
	}
	w, err := dial(portMute)
	if err != nil {
		return err
	}
	errs := make(chan error, 2)
	go func() { _, err := r.Read(make([]byte, 1)); errs <- err }()
	go func() { _, err := w.Write(make([]byte, size)); errs <- err }()
	time.AfterFunc(20*time.Millisecond, func() { fmt.Println("blocked") })
	for range 2 {
		if err := <-errs; !errors.Is(err, syscall.ECONNRESET) {
			return fmt.Errorf("after the peer died: %v", err)
		}
	}
	return nil
}

// peerClosed reads everything the peer sent before it closed, and then fails to
// write instead of blocking for ever.
func peerClosed() error {
	c, err := dial(portHalf)
	if err != nil {
		return err
	}
	defer c.Close()
	if _, err := c.Write([]byte("x")); err != nil {
		return err
	}
	got, err := io.ReadAll(c)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, payload(3<<20)) {
		return errors.New("the end of the data was lost")
	}
	_ = c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write(make([]byte, size)); !errors.Is(err, syscall.ECONNRESET) {
		return fmt.Errorf("write to a closed peer: %v", err)
	}
	return nil
}

// listenerClosed is a server that stops with a connection nobody accepted. The
// client is the same pod, which must also be able to dial itself.
func listenerClosed() error {
	ln, err := platform.Listen(20)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := platform.Dial(ctx, platform.PodName()+".pod", 20)
	if err != nil {
		return err
	}
	_ = ln.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		return fmt.Errorf("the connection was left open: %v", err)
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("accept after close: %v", err)
	}
	_, err = platform.Listen(20)
	return err
}

const (
	lastPiece = 1000
	lastSize  = 900 * lastPiece
)

// lastWords reads from a pod that dies while this one is busy. When it looks
// again, the death and the data are both waiting.
func lastWords() error {
	c, err := dial(portLast)
	if err != nil {
		return err
	}
	defer c.Close()
	got := make([]byte, 1)
	if _, err := io.ReadFull(c, got); err != nil {
		return err
	}
	fmt.Println("busy")
	spin(1500 * time.Millisecond)
	rest, err := io.ReadAll(c)
	if !errors.Is(err, syscall.ECONNRESET) {
		return fmt.Errorf("after the peer died: %v", err)
	}
	if got = append(got, rest...); !bytes.Equal(got, payload(lastSize)) {
		return fmt.Errorf("read %d bytes of the %d that were sent", len(got), lastSize)
	}
	return nil
}

// spin keeps the only thread: nothing that arrives is seen until it ends.
func spin(d time.Duration) {
	for start := time.Now(); time.Since(start) < d; {
	}
}

// freeze listens and then looks away for longer than a dial may take.
func freeze() error {
	ln, err := platform.Listen(portEcho)
	if err != nil {
		return err
	}
	fmt.Println("frozen")
	spin(12 * time.Second)
	c, err := ln.Accept()
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		return fmt.Errorf("a connection that the client gave up: %v", err)
	}
	return nil
}

func dialFrozen() error {
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := platform.Dial(short, "peer", portEcho); !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("dial with a deadline: %v", err)
	}
	_, err := platform.Dial(context.Background(), "peer", portEcho)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		return fmt.Errorf("dial without a deadline: %v", err)
	}
	return nil
}

// stop shows the ways to answer a request to stop.
func stop() error {
	if _, err := platform.Listen(portHTTP); err != nil { // A server has something to wait for.
		return err
	}
	if os.Args[2] == "unaware" {
		fmt.Println("waiting")
		select {}
	}
	ctx, cancel := platform.StopContext(context.Background())
	defer cancel()
	fmt.Println("waiting")
	if os.Args[2] == "frozen" {
		spin(time.Hour)
	}
	<-ctx.Done()
	fmt.Println("asked to stop")
	if os.Args[2] == "stubborn" {
		select {}
	}
	time.Sleep(100 * time.Millisecond) // the work in progress
	fmt.Println("done")
	os.Exit(7)
	return nil
}

func exitWithOpenConn() error {
	c, err := dial(portEcho)
	if err != nil {
		return err
	}
	_, err = c.Write([]byte("bye"))
	return err
}

// payload is the same for the same size, and never repeats inside a window.
func payload(n int) []byte {
	b := make([]byte, n)
	src := rand.NewChaCha8([32]byte{1})
	_, _ = src.Read(b)
	return b
}
