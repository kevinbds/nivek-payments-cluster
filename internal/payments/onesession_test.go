//go:build !js

package payments_test

import (
	"encoding/binary"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
)

// oneSession puts every connection on a single Postgres session, like the
// browser does: a client owns the session from the first message until
// Postgres says that it is outside a transaction. It returns the new
// DATABASE_URL.
func oneSession(t *testing.T, databaseURL string) string {
	t.Helper()
	u, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pooler{backend: backend}
	t.Cleanup(func() { _ = ln.Close(); _ = backend.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	u.Host = ln.Addr().String()
	return u.String()
}

type pooler struct {
	backend net.Conn
	session sync.Mutex // held by the client in a transaction
	once    sync.Once
	hello   []byte // answer of Postgres to the first startup, repeated to everybody
}

func (p *pooler) serve(c net.Conn) {
	defer c.Close()
	startup := make([]byte, 4)
	if _, err := io.ReadFull(c, startup); err != nil {
		return
	}
	startup = append(startup, make([]byte, binary.BigEndian.Uint32(startup)-4)...)
	if _, err := io.ReadFull(c, startup[4:]); err != nil {
		return
	}
	p.once.Do(func() { p.hello, _, _ = p.ask(startup) })
	if _, err := c.Write(p.hello); err != nil {
		return
	}
	owner := false
	defer func() {
		if owner { // the client died inside a transaction
			_, _, _ = p.ask([]byte("Q\x00\x00\x00\x0drollback\x00"))
			p.session.Unlock()
		}
	}()
	for {
		batch, err := readUntil(c, 'S', 'Q', 'X')
		if err != nil || batch[0] == 'X' {
			return
		}
		if !owner {
			p.session.Lock()
			owner = true
		}
		answer, status, err := p.ask(batch)
		if err != nil {
			return
		}
		if status == 'I' {
			owner = false
			p.session.Unlock()
		}
		if _, err := c.Write(answer); err != nil {
			return
		}
	}
}

// ask sends a batch and reads up to ReadyForQuery, whose last byte tells
// whether a transaction is open.
func (p *pooler) ask(batch []byte) (answer []byte, status byte, err error) {
	if _, err := p.backend.Write(batch); err != nil {
		return nil, 0, err
	}
	answer, err = readUntil(p.backend, 'Z')
	if err != nil {
		return nil, 0, err
	}
	return answer, answer[len(answer)-1], nil
}

// readUntil collects messages until one of the given types.
func readUntil(r io.Reader, last ...byte) (all []byte, err error) {
	for {
		head := make([]byte, 5)
		if _, err := io.ReadFull(r, head); err != nil {
			return nil, err
		}
		body := make([]byte, binary.BigEndian.Uint32(head[1:])-4)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		all = append(append(all, head...), body...)
		for _, kind := range last {
			if head[0] == kind {
				return all, nil
			}
		}
	}
}
