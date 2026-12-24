package telemetry

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/series"
)

const queueTimeout = 3 * time.Second

// watchQueue turns the state of the broker into metrics. The stock server has
// no metrics endpoint, only JSON. Nobody else knows how full a stream is, or
// how far behind a consumer is whose pods are all gone.
func (s *Server) watchQueue(ctx context.Context) {
	tick := time.NewTicker(collectEvery)
	defer tick.Stop()
	for {
		s.readQueue(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// readQueue makes one reading. A broker that does not answer is up 0, and its
// other series end instead of repeating old numbers.
func (s *Server) readQueue(ctx context.Context) {
	state, err := queueState(ctx, s.cfg.QueueURL)
	if ctx.Err() != nil {
		return
	}
	c := collector{s: s, now: s.cfg.Now().UnixMilli()}
	put := func(name string, v float64, kv ...string) {
		s.series.AppendOwn(c.sample(series.Gauge, name, v, append([]string{"job", "nats"}, kv...)...))
	}
	if err != nil {
		put("up", 0)
		return
	}
	put("up", 1)
	for _, a := range state.Accounts {
		for _, st := range a.Streams {
			put("nats_stream_messages", float64(st.State.Messages), "stream", st.Name)
			put("nats_stream_bytes", float64(st.State.Bytes), "stream", st.Name)
			put("nats_stream_last_sequence", float64(st.State.LastSequence), "stream", st.Name)
			if st.Config.MaxBytes > 0 {
				put("nats_stream_limit_bytes", float64(st.Config.MaxBytes), "stream", st.Name, "discard", st.Config.Discard)
			}
			for _, cons := range st.Consumers {
				// The others have random names: one series for every restart.
				if cons.Config.Durable != "" {
					// What was delivered and not acked is still work. The
					// autoscaler counts the same way.
					put("nats_consumer_pending", float64(cons.Pending)+float64(cons.AckPending), "stream", st.Name, "consumer", cons.Name)
				}
			}
		}
	}
}

type queueInfo struct {
	Accounts []struct {
		Streams []struct {
			Name   string `json:"name"`
			Config struct {
				MaxBytes int64  `json:"max_bytes"`
				Discard  string `json:"discard"` // new or old
			} `json:"config"`
			State struct {
				Messages     uint64 `json:"messages"`
				Bytes        uint64 `json:"bytes"`
				LastSequence uint64 `json:"last_seq"`
			} `json:"state"`
			Consumers []struct {
				Name   string `json:"name"`
				Config struct {
					Durable string `json:"durable_name"`
				} `json:"config"`
				Pending    uint64 `json:"num_pending"`
				AckPending int    `json:"num_ack_pending"`
			} `json:"consumer_detail"`
		} `json:"stream_detail"`
	} `json:"account_details"`
}

// queueState asks over a connection of its own. One small request every few
// seconds does not need http.Transport, which adds 2 MB to the image.
func queueState(ctx context.Context, base string) (*queueInfo, error) {
	q := url.Values{"acc": {"$G"}, "streams": {"true"}, "consumers": {"true"}, "config": {"true"}}
	req, err := http.NewRequest(http.MethodGet, strings.TrimSuffix(base, "/")+"/jsz?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Close = true
	ctx, cancel := context.WithTimeout(ctx, queueTimeout)
	defer cancel()
	addr := req.URL.Host
	if req.URL.Port() == "" {
		addr = net.JoinHostPort(req.URL.Hostname(), "80")
	}
	conn, err := platform.DialAddr(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(queueTimeout)); err != nil {
		return nil, err
	}
	if err := req.Write(conn); err != nil {
		return nil, err
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the queue answered %s", res.Status)
	}
	var info queueInfo
	return &info, json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&info)
}
