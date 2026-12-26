package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"
)

// shutdownTimeout bounds how long Run waits for in-flight HTTP requests
// when its context ends.
const shutdownTimeout = 5 * time.Second

// Config is the command-line configuration of the exporter.
type Config struct {
	NATSURL string // e.g. nats://localhost:4222
	Listen  string // HTTP listen address, e.g. :9108
}

// Run serves the exporter until ctx ends. It listens before connecting,
// so a busy port fails at once. NATS doesn't have to be up yet: the
// connection retries forever and /healthz answers 503 meanwhile.
func Run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("exporter: listen on %s: %w", cfg.Listen, err)
	}
	defer func() { _ = ln.Close() }()

	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("event-core-exporter"),
		nats.MaxReconnects(-1),
		nats.RetryOnFailedConnect(true),
		nats.ConnectHandler(func(*nats.Conn) { logger.Info("connected to NATS", "url", cfg.NATSURL) }),
		nats.ReconnectHandler(func(*nats.Conn) { logger.Info("reconnected to NATS", "url", cfg.NATSURL) }),
		nats.DisconnectErrHandler(func(c *nats.Conn, err error) {
			if c.IsClosed() {
				return // our own shutdown
			}
			logger.Warn("disconnected from NATS; events are missed until reconnected", "err", err)
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.Warn("NATS error", "err", err)
		}),
	)
	if err != nil {
		return fmt.Errorf("exporter: connect to %s: %w", cfg.NATSURL, err)
	}
	defer nc.Close()

	e := New(logger)
	if err := e.Start(nc); err != nil {
		return err
	}

	srv := &http.Server{Handler: e.Handler(), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	logger.Info("exporter serving", "listen", ln.Addr().String(), "nats_url", cfg.NATSURL)

	select {
	case err := <-serveErr:
		return fmt.Errorf("exporter: serve http: %w", err)
	case <-ctx.Done():
	}
	logger.Info("exporter shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("exporter: shut down http: %w", err)
	}
	return nil
}
