// Command exporter subscribes to all event-core traffic over plain NATS
// and serves Prometheus metrics on /metrics and liveness on /healthz.
//
//	exporter [--nats-url nats://localhost:4222] [--listen :9108]
//
// The NATS_URL environment variable overrides the default URL; the flag
// wins over the environment.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Elven9/event-core/internal/exporter"
)

const (
	defaultNATSURL = "nats://localhost:4222"
	defaultListen  = ":9108"
)

func main() {
	os.Exit(run())
}

func run() int {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := exporter.Run(ctx, cfg, logger); err != nil {
		logger.Error("exporter failed", "err", err)
		return 1
	}
	return 0
}

// parseConfig reads the flags in args. NATS_URL from getenv replaces
// the default URL; an explicit --nats-url wins over it.
func parseConfig(args []string, getenv func(string) string, output io.Writer) (exporter.Config, error) {
	natsURL := defaultNATSURL
	if v := getenv("NATS_URL"); v != "" {
		natsURL = v
	}
	var cfg exporter.Config
	fs := flag.NewFlagSet("exporter", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&cfg.NATSURL, "nats-url", natsURL, "NATS server URL (env NATS_URL)")
	fs.StringVar(&cfg.Listen, "listen", defaultListen, "HTTP listen address for /metrics and /healthz")
	if err := fs.Parse(args); err != nil {
		return exporter.Config{}, err
	}
	if fs.NArg() > 0 {
		err := fmt.Errorf("unexpected arguments: %v", fs.Args())
		_, _ = fmt.Fprintln(output, err)
		return exporter.Config{}, err
	}
	return cfg, nil
}
