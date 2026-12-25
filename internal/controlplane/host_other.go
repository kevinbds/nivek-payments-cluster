//go:build !linux && !js

package controlplane

import (
	"errors"
	"net"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

func newHost(string) (host.Host, func(), error) {
	return nil, nil, errors.New("pods run as processes on Linux or as workers in a browser, not here")
}

func listen(port int) (net.Listener, error) { return platform.Listen(port) }
