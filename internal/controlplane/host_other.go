//go:build !linux && !js

package controlplane

import (
	"errors"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
)

func newHost(string) (host.Host, func(), error) {
	return nil, nil, errors.New("pods run as processes on Linux or as workers in a browser, not here")
}
