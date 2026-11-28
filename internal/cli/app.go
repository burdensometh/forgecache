// Package cli maps the executable's flags and JSON receipts to the core API.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"forgecache/cache"
	"forgecache/retention"
)

const usage = `Usage: forgecache [-config FILE] COMMAND [OPTIONS]

Commands:
  config    Print the resolved configuration
  run       Execute a v1 plan or reuse verified action results
  bind      Resolve a plan action key from stored trees and manifests
  snapshot  Import a v1 input tree, optionally attaching a pin
  inspect   Read and verify an action, tree or manifest
  restore   Materialize a cached action or an input tree
  pin       Retain one or more tree or manifest roots until expiry
  unpin     Remove a durable pin
  leases    List durable and execution leases
  checkpoints List named plan checkpoints and their action progress
  checkpoint-clear Forget one named checkpoint without touching cached actions
  collect   Reconcile retention policy and reclaim unreferenced objects
  audit     Inspect store integrity and reference density

Use forgecache COMMAND -h for command flags.
`

type app struct {
	ctx    context.Context
	out    io.Writer
	config Config
}

type handler func(app, []string) error

var commands = map[string]handler{
	"config":           runConfig,
	"run":              runPlan,
	"bind":             runBind,
	"snapshot":         runSnapshot,
	"inspect":          runInspect,
	"restore":          runRestore,
	"pin":              runPin,
	"unpin":            runUnpin,
	"leases":           runLeases,
	"checkpoints":      runCheckpoints,
	"checkpoint-clear": runCheckpointClear,
	"collect":          runCollect,
	"audit":            runAudit,
}

type usageError struct {
	err error
}

func (e usageError) Error() string { return e.err.Error() }
func (e usageError) Unwrap() error { return e.err }

func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	global := flag.NewFlagSet("forgecache", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	global.Usage = func() { fmt.Fprint(stdout, usage) }
	config := global.String("config", "", "configuration JSON file")
	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(stderr, err)
		return 2
	}
	if global.NArg() == 0 {
		global.Usage()
		return 2
	}
	name := global.Arg(0)
	if name == "help" {
		global.Usage()
		return 0
	}
	run, ok := commands[name]
	if !ok {
		fmt.Fprintf(stderr, "unknown command %q\n", name)
		return 2
	}
	cfg, err := loadConfig(*config)
	if err != nil {
		fmt.Fprintf(stderr, "config: %v\n", err)
		return 2
	}
	instance := app{ctx: ctx, out: stdout, config: cfg}
	if err := run(instance, global.Args()[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		var invalid usageError
		if errors.As(err, &invalid) {
			return 2
		}
		return 1
	}
	return 0
}

func (a app) flags(name, description string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Usage = func() {
		fmt.Fprintf(a.out, "Usage: forgecache %s [OPTIONS]\n\n%s\n\nOptions:\n", name, description)
		flags.SetOutput(a.out)
		flags.PrintDefaults()
		flags.SetOutput(io.Discard)
	}
	return flags
}

func parse(flags *flag.FlagSet, args []string, positional bool) error {
	if err := flags.Parse(args); err != nil {
		return usageError{err}
	}
	if !positional && flags.NArg() != 0 {
		return usageErr("unexpected positional argument %q", flags.Arg(0))
	}
	return nil
}

func usageErr(format string, args ...any) error {
	return usageError{fmt.Errorf(format, args...)}
}

func (a app) emit(value any, prior error) error {
	encoder := json.NewEncoder(a.out)
	encoder.SetEscapeHTML(false)
	return errors.Join(prior, encoder.Encode(value))
}

func (a app) open() (*cache.Store, error) {
	return cache.Open(a.config.Store, a.config.MaxBlobBytes)
}

func (a app) retention() (retention.Manager, error) {
	store, err := a.open()
	return retention.Manager{Store: store}, err
}

func runConfig(a app, args []string) error {
	flags := a.flags("config", "Show resolved configuration and policy.")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	return a.emit(a.config, nil)
}
