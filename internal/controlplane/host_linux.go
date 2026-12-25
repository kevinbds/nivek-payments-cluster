package controlplane

import (
	"net"
	"os"
	"path/filepath"
	"strconv"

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

// listen does not use platform.Listen, which is for pods and takes every
// address when LISTEN_HOST is empty.
func listen(port int) (net.Listener, error) {
	return net.Listen("tcp", net.JoinHostPort(platform.Env("LISTEN_HOST", "127.0.0.1"), strconv.Itoa(port)))
}
