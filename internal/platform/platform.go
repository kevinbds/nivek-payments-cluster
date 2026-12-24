// Package platform hides where a service is running. The same code gets its
// connections from the browser kernel (js/wasm) or from the operating system.
package platform

import (
	"context"
	"net"
	"net/http"
	"os"
	"time"
)

// Well-known ports, the same in the browser and on Kubernetes.
const (
	PortHTTP     = 8080
	PortNATS     = 4222
	PortPostgres = 5432
	PortOTLP     = 4318
)

// Env returns the value of a variable or the fallback when it is empty.
func Env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// PodName identifies this replica in logs, traces and consumer names.
func PodName() string {
	if v := os.Getenv("POD_NAME"); v != "" {
		return v
	}
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "local"
	}
	return h
}

// HTTPClient talks to other services by name: http://payments-api:8080/...
// It leaves no trace; service.HTTPClient does.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: Transport()}
}

// Transport is an HTTP transport whose connections come from Dial. Setting
// DialContext also keeps Go from using the page's fetch under js/wasm.
func Transport() *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			// net/http detaches this context from the timeout of the request.
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return DialAddr(ctx, addr)
		},
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	}
}
