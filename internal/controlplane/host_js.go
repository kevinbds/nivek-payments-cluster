//go:build js && wasm

package controlplane

import (
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host/podhost"
)

func newHost(string) (host.Host, func(), error) {
	h, err := podhost.New()
	return h, func() {}, err
}
