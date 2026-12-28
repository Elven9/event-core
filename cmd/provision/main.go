// Command provision creates and updates event-core's JetStream streams
// and consumers. It is safe to run any number of times and never
// deletes anything.
//
//	provision [--nats-url nats://localhost:4222] [--dry-run] [--timeout 30s]
//
// NATS_URL overrides the default URL; the flag wins over the env.
// Exit codes: 0 done (or dry run ok), 1 validation error, 2 server or
// connection error.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Elven9/event-core/internal/topology"
)

// Exit codes.
const (
	exitOK         = 0
	exitValidation = 1
	exitServer     = 2
)

const defaultURL = "nats://localhost:4222"

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

// run is the whole command; it returns the exit code. getenv reads the
// environment.
func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	url := defaultURL
	if env := getenv("NATS_URL"); env != "" {
		url = env
	}
	fs := flag.NewFlagSet("provision", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&url, "nats-url", url, "NATS server URL (env NATS_URL)")
	dryRun := fs.Bool("dry-run", false, "only print the changes")
	timeout := fs.Duration("timeout", 30*time.Second, "bound for the whole run")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitValidation
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "provision: unexpected arguments %v\n", fs.Args())
		return exitValidation
	}

	pools, err := topology.Pools(nil)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "provision: %v\n", err)
		return exitValidation
	}
	if err := topology.Validate(pools); err != nil {
		_, _ = fmt.Fprintf(stderr, "provision: %v\n", err)
		return exitValidation
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := provision(ctx, url, pools, *dryRun, *timeout, stdout, stderr); err != nil {
		_, _ = fmt.Fprintf(stderr, "provision: %v\n", err)
		if errors.Is(err, topology.ErrUncoveredRoute) || errors.Is(err, topology.ErrInvalidKind) {
			return exitValidation
		}
		return exitServer
	}
	return exitOK
}

func provision(ctx context.Context, url string, pools []string, dryRun bool, timeout time.Duration, stdout, stderr io.Writer) error {
	nc, err := nats.Connect(url, nats.Timeout(timeout), nats.Name("event-core-provision"))
	if err != nil {
		return fmt.Errorf("connect to %s: %w", url, err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

	changes, err := topology.Apply(ctx, js, pools, dryRun)
	for _, c := range changes {
		line := c.Kind + " " + c.Name + " " + c.Action
		if len(c.Diff) > 0 {
			line += " " + strings.Join(c.Diff, ",")
		}
		_, _ = fmt.Fprintln(stdout, line)
	}
	if err != nil {
		return err
	}

	streams, consumers, err := topology.Unknown(ctx, js, pools)
	if err != nil {
		return err
	}
	for _, s := range streams {
		_, _ = fmt.Fprintf(stderr, "warning: stream %s is not defined by event-core; left as is\n", s)
	}
	for _, c := range consumers {
		_, _ = fmt.Fprintf(stderr, "warning: consumer %s on JOBS is not defined by event-core; left as is\n", c)
	}
	if dryRun {
		_, _ = fmt.Fprintln(stderr, "dry run: nothing was changed")
	}
	return nil
}
