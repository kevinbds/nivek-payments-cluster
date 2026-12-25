//go:build !js

package httpjson

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The size of a body has a limit, and so has the time it takes. The time of the
// handler does not count.
func TestSlowBody(t *testing.T) {
	bodyTime = 200 * time.Millisecond
	t.Cleanup(func() { bodyTime = 10 * time.Second })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var v map[string]int
		if !Decode(w, r, 100, &v) {
			return
		}
		select {
		case <-time.After(2 * bodyTime):
			Answer(w, http.StatusOK, v)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	for body, want := range map[string]int{`{"a":1}`: 200, `{"a":`: 408} {
		c, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.WriteString(c, "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 7\r\n\r\n"+body); err != nil {
			t.Fatal(err)
		}
		from := bufio.NewReader(c)
		res, err := http.ReadResponse(from, nil)
		if err != nil {
			t.Fatal(body, err)
		}
		answer, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want || len(answer) == 0 {
			t.Fatalf("%s: %d %q %v", body, res.StatusCode, answer, err)
		}
		if want == 408 {
			if _, err := from.ReadByte(); err != io.EOF {
				t.Fatal("the connection is still open", err)
			}
		}
	}
}
