//go:build !js

package multiverse

import (
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
)

// TestMirror is what makes the double of Postgres worth something: in the same
// universes, a real server answers every statement too. At the end payments-api
// looks for what is wrong in the real tables, with its own SQL.
func TestMirror(t *testing.T) {
	m := dial(t, testkit.Postgres(t))
	Prepare(m)
	compared := 0
	for _, c := range configs {
		if c.config.ManySessions {
			continue
		}
		compare := func(u Universe) {
			double, real := play(t, u, c.config, Options{}), play(t, u, c.config, Options{Mirror: m})
			if double.Fingerprint != real.Fingerprint {
				t.Errorf("%s: watching changed the history of %v", c.name, double)
			}
			if fine := len(double.Violations) == 0; fine != real.Report.OK {
				t.Errorf("%s: %v\nand GET /v1/invariants says %+v", c.name, double, *real.Report)
			}
			compared += real.Compared
		}
		for seed := range uint64(25) {
			compare(Born(seed))
		}
		if c.breaks != "" {
			compare(broken(t, c.config, c.breaks).Universe)
		}
	}
	t.Logf("%d answers, all the same", compared)
}

// server is a connection that speaks raw protocol.
type server struct{ net.Conn }

func dial(t *testing.T, url string) server {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("tcp", net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	hello := []byte("\x00\x03\x00\x00user\x00" + cfg.User + "\x00database\x00" + cfg.Database + "\x00\x00")
	s := server{c}
	s.Exchange(append(binary.BigEndian.AppendUint32(nil, uint32(len(hello)+4)), hello...))
	return s
}

func (s server) Exchange(raw []byte) (answer []byte) {
	if _, err := s.Write(raw); err != nil {
		panic(err)
	}
	for {
		head := make([]byte, 5)
		if _, err := io.ReadFull(s, head); err != nil {
			panic(err)
		}
		body := make([]byte, binary.BigEndian.Uint32(head[1:])-4)
		if _, err := io.ReadFull(s, body); err != nil {
			panic(err)
		}
		answer = append(append(answer, head...), body...)
		if head[0] == 'Z' {
			return answer
		}
	}
}
