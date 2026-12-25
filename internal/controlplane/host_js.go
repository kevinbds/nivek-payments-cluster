//go:build js && wasm

package controlplane

import (
	"net"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host/podhost"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

func newHost(string) (host.Host, func(), error) {
	h, err := podhost.New()
	return h, func() {}, err
}

func listen(port int) (net.Listener, error) { return platform.Listen(port) }
