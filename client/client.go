// Package client is event-core's public API: connect to NATS and push
// jobs, without knowing NATS itself (D2).
package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/internal/bus"
)

// Defaults for zero Config fields.
const (
	defaultURL           = "nats://localhost:4222"
	defaultMaxReconnects = -1
	defaultReconnectWait = 2 * time.Second
	// defaultWSPingInterval is short so that a dead link through a
	// WebSocket proxy is found within about a minute.
	defaultWSPingInterval   = 20 * time.Second
	defaultNATSPingInterval = 2 * time.Minute
)

// Allowed range of Config.PingInterval.
const (
	minPingInterval = time.Second
	maxPingInterval = 10 * time.Minute
)

// Config configures a connection.
type Config struct {
	// URL is "nats://host:4222" (default "nats://localhost:4222"),
	// "ws://host:port" or "wss://host[:port]" (port 443 when left out).
	// Its scheme alone picks the transport; it is matched
	// case-insensitively.
	URL string
	// Name is required; it is the NATS client name and the Ec-Source of
	// every published event.
	Name string
	// MaxReconnects is the number of reconnect attempts; negative means
	// forever. 0 (the zero value) means the default, -1 (forever), so a
	// connection without reconnects can't be configured.
	MaxReconnects int
	ReconnectWait time.Duration // default 2s
	Logger        *slog.Logger  // default slog.Default()
	// WebSocketHeaders are added to the HTTP upgrade request of every WebSocket
	// connection attempt, reconnects included. Only allowed with ws:// or wss:// URLs.
	WebSocketHeaders http.Header
	// PingInterval is how often the client pings the server. Default: 20s for
	// ws:// and wss:// URLs, 2m for nats://. Allowed: 1s..10m.
	PingInterval time.Duration
}

// Conn is a connection to NATS. Create it with Connect and release it
// with Close. It is safe for concurrent use.
type Conn struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	cfg    Config // with defaults applied
	logger *slog.Logger
	closed chan struct{} // closed when nc is closed
	outbox *outbox       // retries outcome events; started by Connect

	consumersMu    sync.Mutex
	consumers      map[string]struct{} // "pool/kind" pairs whose consumer Push found
	consumerChecks int                 // consumer checks Push sent, for tests
}

// Connect connects to NATS. ctx bounds the initial connect: when its
// deadline passes or it is canceled first, Connect returns a wrapped
// connect error. After that, the connection reconnects on its own as
// configured, and runtime errors are logged through Config.Logger.
func Connect(ctx context.Context, cfg Config) (*Conn, error) {
	if cfg.Name == "" {
		return nil, fmt.Errorf("%w: Config.Name is empty", ErrInvalidOption)
	}
	cfg = withDefaults(cfg)
	if err := validate(cfg); err != nil {
		return nil, err
	}
	c := &Conn{cfg: cfg, logger: cfg.Logger, closed: make(chan struct{})}
	// The outbox exists before the connection so the reconnect handler
	// can signal it; its publisher and connected check only run once an
	// entry was published, after Connect has set c.nc and c.js.
	c.outbox = newOutbox(c.publishEvent, func() bool { return c.nc.IsConnected() }, c.closed, c.logger)

	opts := []nats.Option{
		nats.Name(cfg.Name),
		nats.MaxReconnects(cfg.MaxReconnects),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.PingInterval(cfg.PingInterval),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			c.logger.Warn("client: disconnected from NATS", "name", cfg.Name, "error", err)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			c.logger.Info("client: reconnected to NATS", "name", cfg.Name, "url", nc.ConnectedUrlRedacted())
			c.outbox.reconnect()
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			attrs := []any{"name", cfg.Name, "error", err}
			if sub != nil {
				attrs = append(attrs, "subject", sub.Subject)
			}
			c.logger.Error("client: NATS async error", attrs...)
		}),
		nats.ClosedHandler(func(*nats.Conn) { close(c.closed) }),
	}
	if len(cfg.WebSocketHeaders) > 0 {
		// nats.go sends them in every handshake, reconnects included.
		opts = append(opts, nats.WebSocketConnectionHeaders(cfg.WebSocketHeaders))
	}
	if deadline, ok := ctx.Deadline(); ok {
		// The dial and handshake timeout; the select below also covers
		// a server that is slow in some other way.
		opts = append(opts, nats.Timeout(max(time.Until(deadline), time.Millisecond)))
	}

	nc, err := connect(ctx, cfg.URL, opts)
	if err != nil {
		c.outbox.close()
		return nil, fmt.Errorf("client: connect to %s: %w", cfg.URL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		c.outbox.close()
		nc.Close()
		return nil, fmt.Errorf("client: create JetStream handle: %w", err)
	}
	c.nc, c.js = nc, js
	return c, nil
}

// connect runs nats.Connect, which takes no context, so that it returns
// when ctx is done. An abandoned connect that succeeds later is closed.
func connect(ctx context.Context, url string, opts []nats.Option) (*nats.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type result struct {
		nc  *nats.Conn
		err error
	}
	done := make(chan result, 1)
	go func() {
		nc, err := nats.Connect(url, opts...)
		done <- result{nc, err}
	}()
	select {
	case r := <-done:
		return r.nc, r.err
	case <-ctx.Done():
		go func() {
			if r := <-done; r.nc != nil {
				r.nc.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func withDefaults(cfg Config) Config {
	if cfg.URL == "" {
		cfg.URL = defaultURL
	}
	if cfg.MaxReconnects == 0 {
		cfg.MaxReconnects = defaultMaxReconnects
	}
	if cfg.ReconnectWait == 0 {
		cfg.ReconnectWait = defaultReconnectWait
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.PingInterval == 0 {
		cfg.PingInterval = defaultNATSPingInterval
		if isWebSocketURL(cfg.URL) {
			cfg.PingInterval = defaultWSPingInterval
		}
	}
	return cfg
}

// validate checks the Config fields that depend on each other or have a
// range, after defaults are applied.
func validate(cfg Config) error {
	if len(cfg.WebSocketHeaders) > 0 && !isWebSocketURL(cfg.URL) {
		return fmt.Errorf("%w: Config.WebSocketHeaders need a ws:// or wss:// URL", ErrInvalidOption)
	}
	if cfg.PingInterval < minPingInterval || cfg.PingInterval > maxPingInterval {
		return fmt.Errorf("%w: Config.PingInterval %s is outside %s..%s", ErrInvalidOption, cfg.PingInterval, minPingInterval, maxPingInterval)
	}
	return nil
}

// isWebSocketURL reports whether url has the ws or wss scheme, in any
// case. nats.go picks the WebSocket transport by the same scheme.
func isWebSocketURL(url string) bool {
	scheme, _, ok := strings.Cut(url, "://")
	return ok && (strings.EqualFold(scheme, "ws") || strings.EqualFold(scheme, "wss"))
}

// publishEvent publishes one try of an outbox entry with event ID id.
func (c *Conn) publishEvent(ctx context.Context, ev proto.Message, id string) error {
	_, err := bus.Publish(ctx, c.nc, c.js, c.cfg.Name, ev, id)
	return err
}

// Close stops the outbox from taking new events and waits up to 30 s
// for its queue to empty, logging the events still queued after that.
// Then it drains the connection: it waits for pending publishes and
// subscriptions to finish, then closes it. Calling Close again returns
// nil.
func (c *Conn) Close() error {
	c.outbox.close()
	if c.nc.IsClosed() {
		return nil
	}
	if err := c.nc.Drain(); err != nil {
		if errors.Is(err, nats.ErrConnectionClosed) {
			return nil
		}
		return fmt.Errorf("client: drain: %w", err)
	}
	<-c.closed
	if err := c.nc.LastError(); errors.Is(err, nats.ErrDrainTimeout) {
		return fmt.Errorf("client: drain: %w", err)
	}
	return nil
}
