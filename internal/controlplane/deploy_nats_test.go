//go:build !js

package controlplane

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/nats-io/nats-server/v2/server"
)

// The stock image reads the settings from the arguments in the manifest. The
// server that reads them here is the same one.
func TestSettingsOfTheStockBroker(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(base, "nats.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	objects, err := manifest.Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	var script string
	for _, o := range objects {
		if d, ok := o.Value.(*manifest.Deployment); ok {
			script = strings.Join(d.Spec.Template.Container().Args, "\n")
		}
	}
	_, conf, _ := strings.Cut(script, "<<EOF\n")
	conf, _, found := strings.Cut(conf, "\nEOF\n")
	if !found {
		t.Fatalf("no file in %q", script)
	}
	file := filepath.Join(t.TempDir(), "nats.conf")
	if err := os.WriteFile(file, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	o, err := server.ProcessConfigFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !o.JetStream || !o.SyncAlways || o.StoreDir != "/data" || o.HTTPPort != 8080 {
		t.Errorf("JetStream %v, sync always %v, store %q, monitoring %d", o.JetStream, o.SyncAlways, o.StoreDir, o.HTTPPort)
	}
	var need int64
	for _, s := range natsx.Streams {
		need += s.MaxBytes
	}
	if o.JetStreamMaxStore < need {
		t.Errorf("the streams may take %d MiB and the server has %d", need>>20, o.JetStreamMaxStore>>20)
	}
}
