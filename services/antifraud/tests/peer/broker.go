//go:build !js

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http/httptest"
	"os"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry"
	"github.com/nats-io/nats-server/v2/server"
)

func init() { commands["backend"] = backend }

func backend(ctx context.Context, args []string) error {
	log.SetOutput(os.Stderr) // stdout is for the addresses
	port := server.RANDOM_PORT
	if len(args) > 1 {
		var err error
		if port, err = strconv.Atoi(args[1]); err != nil {
			return err
		}
	}
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: port, NoSigs: true, NoLog: true, JetStream: true, StoreDir: args[0]})
	if err != nil {
		return err
	}
	s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		return errors.New("nats did not start")
	}
	if err := os.Setenv("NATS_URL", s.ClientURL()); err != nil {
		return err
	}
	q, err := natsx.Connect(ctx, "peer")
	if err != nil {
		return err
	}
	q.Close()

	t, err := telemetry.New(telemetry.Config{TracesPerSecond: 1e6})
	if err != nil {
		return err
	}
	receiver, api := httptest.NewServer(t.Receiver()), httptest.NewServer(t.API())
	line, err := json.Marshal(map[string]string{"nats": s.ClientURL(), "otlp": receiver.URL, "api": api.URL})
	if err != nil {
		return err
	}
	fmt.Println(string(line))

	// Ends with the test that started it, however that one ends.
	_, err = io.Copy(io.Discard, os.Stdin)
	s.Shutdown()
	s.WaitForShutdown()
	return err
}
