package controlplane

import (
	"os"
	"path/filepath"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host/process"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

func newHost(dir string) (host.Host, func(), error) {
	self, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	h, err := process.New(filepath.Join(dir, "host"), platform.Env("IMAGES_DIR", filepath.Dir(self)))
	if err != nil {
		return nil, nil, err
	}
	return h, h.Close, nil
}
