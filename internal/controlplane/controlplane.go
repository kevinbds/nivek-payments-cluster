// Package controlplane is a small orchestrator. It is inspired by Kubernetes:
// it reads a subset of its YAML, uses its names and copies the behavior of its
// controllers where this cluster needs them. It is not Kubernetes: there is one
// control plane, one kind of workload and no API machinery.
//
// Environment:
//
//	STATE_DIR              directory of the state, default /data
//	CLUSTER_MEMORY_MIB     sum of the memory limits that may run, default 2560
//	RESTART_BACKOFF        first delay of a container that keeps ending, default 10s
//	RESTART_BACKOFF_MAX    longest delay, default 5m
//	AUTOSCALER_PERIOD      time between two readings of the queue, default 5s
//	NATS_MONITOR_URL       monitoring endpoint of the queue, default http://nats:8080
//	CONTROL_PLANE_PORT     port of the API, default 8080
//
// On Linux, where pods are child processes:
//
//	IMAGES_DIR             one executable per image, default the directory of this one
//	LISTEN_HOST            address of the API, default 127.0.0.1
//	-manifests <path>      file or directory to apply at the start
//
// The API has no authorization, and a manifest says which programs run and with
// which arguments. Whoever reaches it can do on this machine what the user of
// the control plane can. With the default that is every user of the machine, and
// another LISTEN_HOST needs a network where everybody may. An address such as
// 0.0.0.0 includes the ones of the pods: then CONTROL_PLANE_PORT must be a port
// that no pod uses.
package controlplane

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/api"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/controller"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"golang.org/x/sync/errgroup"
)

func init() { service.Register("control-plane", run) }

// saveInterval bounds the writes of changes that nobody waits for.
const saveInterval = 250 * time.Millisecond

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("control-plane", flag.ContinueOnError)
	manifests := flags.String("manifests", "", "YAML file or directory to apply at the start")
	if err := flags.Parse(args); err != nil {
		return err
	}
	cfg, port, err := configuration()
	if err != nil {
		return err
	}
	dir := platform.Env("STATE_DIR", "/data")
	// First, because it refuses a directory that another control plane uses.
	pods, closeHost, err := newHost(dir)
	if err != nil {
		return err
	}
	defer closeHost()
	state, err := store.Open(dir)
	if err != nil {
		return err
	}
	// Before the pods of an earlier control plane are taken over: closeHost ends
	// them, and a port that is in use is no reason for that.
	ln, err := listen(port)
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()
	c := controller.New(state, pods, cfg)
	if *manifests != "" {
		if err := applyFiles(c, *manifests); err != nil {
			return err
		}
	}

	var ready atomic.Bool
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return state.Run(ctx, saveInterval) })
	g.Go(func() error { return c.Run(ctx, func() { ready.Store(true) }) })
	g.Go(func() error {
		return service.Serve(ctx, ln, api.SameMachine(ln.Addr(), api.New(c, ctx.Done())), func(context.Context) error {
			if !ready.Load() {
				return errors.New("still looking for the running pods")
			}
			return nil
		})
	})
	return errors.Join(g.Wait(), state.Flush())
}

func configuration() (cfg controller.Config, port int, err error) {
	number := func(name string, def int) int {
		n, bad := strconv.Atoi(platform.Env(name, strconv.Itoa(def)))
		if bad != nil || n < 1 {
			err = errors.Join(err, fmt.Errorf("%s must be a positive number", name))
		}
		return n
	}
	duration := func(name string) time.Duration {
		text := platform.Env(name, "")
		if text == "" {
			return 0
		}
		d, bad := time.ParseDuration(text)
		if bad != nil || d <= 0 {
			err = errors.Join(err, fmt.Errorf("%s must be a positive duration such as 10s", name))
		}
		return d
	}
	cfg = controller.Config{
		MemoryBudget: int64(number("CLUSTER_MEMORY_MIB", 2560)) << 20, AutoscalerPeriod: duration("AUTOSCALER_PERIOD"),
		RestartBackoff: duration("RESTART_BACKOFF"), RestartBackoffMax: duration("RESTART_BACKOFF_MAX"),
	}
	port = number("CONTROL_PLANE_PORT", platform.PortHTTP)
	return cfg, port, err
}

// applyFiles applies a file, or the .yaml files of a directory as one set.
func applyFiles(c *controller.Cluster, path string) error {
	files := []string{path}
	if info, err := os.Stat(path); err != nil {
		return err
	} else if info.IsDir() {
		if files, err = filepath.Glob(filepath.Join(path, "*.yaml")); err != nil {
			return err
		}
	}
	if len(files) == 0 {
		return fmt.Errorf("%s: %w", path, fs.ErrNotExist)
	}
	slices.Sort(files)
	var objects []manifest.Object
	declared := map[string]string{} // Kind/name to file
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		o, err := manifest.Parse(b)
		if err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		for _, x := range o {
			id := x.Kind + "/" + x.Name
			if other := declared[id]; other != "" {
				return fmt.Errorf("%s: %s is already declared in %s", f, id, other)
			}
			declared[id] = f
		}
		objects = append(objects, o...)
	}
	_, err := c.Apply(objects, false)
	return err
}
