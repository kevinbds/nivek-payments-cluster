// Command queue publishes numbered messages or handles them, with the client
// that every service uses.
//
//	queue publish <first> <last>
//	queue consume
//	queue count
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
)

func main() {
	log.SetFlags(0)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := natsx.Connect(ctx, "queue")
	if err != nil {
		return err
	}
	defer c.Close()
	switch os.Args[1] {
	case "publish":
		first, err := strconv.Atoi(os.Args[2])
		if err != nil {
			return err
		}
		last, err := strconv.Atoi(os.Args[3])
		if err != nil {
			return err
		}
		return publish(ctx, c, first, last)
	case "consume":
		return c.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "test", Subjects: []string{"payments.requested"},
			AckWait: 3 * time.Second, Concurrency: 8},
			func(_ context.Context, m natsx.Message) error { fmt.Println("handled", m.ID); return nil })
	default:
		s, err := c.JS.Stream(ctx, "PAYMENTS")
		if err != nil {
			return err
		}
		// Messages leave the stream when they are acked. The sequence does not go back.
		state := s.CachedInfo().State
		fmt.Printf("stored %d, waiting %d\n", state.LastSeq, state.Msgs)
		return nil
	}
}

// publish sends from 8 goroutines. A message without an answer is sent again
// with the same id, because nobody knows whether the broker stored it.
func publish(ctx context.Context, c *natsx.Client, first, last int) error {
	ids := make(chan int)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for id := range ids {
				for {
					once, cancel := context.WithTimeout(ctx, 2*time.Second)
					err := c.Publish(once, "payments.requested", strconv.Itoa(id), []byte(`{"n":`+strconv.Itoa(id)+`}`))
					cancel()
					if err == nil {
						fmt.Println("stored", id)
						break
					}
					if ctx.Err() != nil {
						return
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
		})
	}
	for id := first; id <= last; id++ {
		ids <- id
	}
	close(ids)
	wg.Wait()
	return ctx.Err()
}
