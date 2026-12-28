// Package testkit starts an embedded nats-server for tests.
//
// It serves event-core's own tests and the tests of repos that import
// event-core. It must never be used in production code paths, and it
// doesn't import package client, so client's own tests can use it.
package testkit

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Elven9/event-core/internal/topology"
)

// readyTimeout is how long RunServer waits for the server to accept
// connections before failing the test.
const readyTimeout = 5 * time.Second

// provisionTimeout bounds connecting to the server and applying the
// topology.
const provisionTimeout = 10 * time.Second

// config holds the settings changed by Options.
type config struct {
	withoutTopology  bool
	withoutJetStream bool
	withWebSocket    bool
	pools            []string
}

// Option changes how RunServer starts the server.
type Option func(*config)

// WithoutTopology starts the server without streams and consumers, e.g.
// to test provisioning itself.
func WithoutTopology() Option {
	return func(c *config) { c.withoutTopology = true }
}

// WithoutJetStream starts the server with JetStream off. It implies
// WithoutTopology, since streams and consumers need JetStream.
func WithoutJetStream() Option {
	return func(c *config) {
		c.withoutJetStream = true
		c.withoutTopology = true
	}
}

// WithWebSocket also starts the server's WebSocket listener on 127.0.0.1
// with a random free port and without TLS. Server.WebSocketURL returns
// its URL.
func WithWebSocket() Option {
	return func(c *config) { c.withWebSocket = true }
}

// WithPools provisions these pools in addition to "default". Ignored with
// WithoutTopology. Invalid names fail the test.
func WithPools(pools ...string) Option {
	return func(c *config) { c.pools = append(c.pools, pools...) }
}

// Server is an embedded nats-server running inside the test process.
type Server struct {
	opts *server.Options // as started first; Restart reuses them
	srv  *server.Server
}

// RunServer starts an embedded nats-server with JetStream on 127.0.0.1
// and a random free port, and registers its shutdown with t.Cleanup.
// The JetStream store lives in t.TempDir().
func RunServer(t testing.TB, opts ...Option) *Server {
	t.Helper()

	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}

	sopts := &server.Options{
		Host:   "127.0.0.1",
		Port:   server.RANDOM_PORT,
		NoLog:  true,
		NoSigs: true,
	}
	if cfg.withWebSocket {
		sopts.Websocket = server.WebsocketOpts{
			Host:  "127.0.0.1",
			Port:  server.RANDOM_PORT,
			NoTLS: true,
		}
	}
	if !cfg.withoutJetStream {
		sopts.JetStream = true
		sopts.StoreDir = t.TempDir()
	}
	s := &Server{opts: sopts, srv: start(t, sopts.Clone())}
	t.Cleanup(func() {
		s.srv.Shutdown()
		s.srv.WaitForShutdown()
	})

	if !cfg.withoutTopology {
		provision(t, s, cfg.pools)
	}
	return s
}

// provision creates event-core's streams and consumers on s with
// topology.Apply, the same code cmd/provision runs. It provisions the
// job kinds registered in the test binary for "default" and pools.
func provision(t testing.TB, s *Server, pools []string) {
	t.Helper()

	all, err := topology.Pools(pools)
	if err != nil {
		t.Fatalf("testkit: provision: pools %q: %v", pools, err)
	}

	nc, err := nats.Connect(s.URL())
	if err != nil {
		t.Fatalf("testkit: provision: connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("testkit: provision: jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), provisionTimeout)
	defer cancel()
	if _, err := topology.Apply(ctx, js, all, false); err != nil {
		t.Fatalf("testkit: provision: %v", err)
	}
}

// URL returns the client URL of the server, nats://127.0.0.1:<port>.
func (s *Server) URL() string {
	return "nats://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(s.port()))
}

// WebSocketURL returns the WebSocket URL of the server,
// ws://127.0.0.1:<port>. It returns "" when the server was started
// without WithWebSocket.
func (s *Server) WebSocketURL() string {
	if s.opts.Websocket.Port == 0 {
		return ""
	}
	return "ws://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(s.wsPort()))
}

// Restart stops the server and starts it again on the same ports with
// the same JetStream store dir, so stored data survives.
func (s *Server) Restart(t testing.TB) {
	t.Helper()

	port := s.port()
	var wsPort int
	if s.opts.Websocket.Port != 0 {
		wsPort = s.wsPort()
	}
	s.srv.Shutdown()
	s.srv.WaitForShutdown()

	opts := s.opts.Clone()
	opts.Port = port
	if wsPort != 0 {
		opts.Websocket.Port = wsPort
	}
	s.srv = start(t, opts)
}

// port returns the port the server actually listens on.
func (s *Server) port() int {
	return s.srv.Addr().(*net.TCPAddr).Port
}

// wsPort returns the port the WebSocket listener actually listens on.
// nats-server records it in its options once it listens, and reports it
// only through its WebSocket URL.
func (s *Server) wsPort() int {
	u, err := url.Parse(s.srv.WebsocketURL())
	if err != nil {
		return 0
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		return 0
	}
	return port
}

// start creates and starts a server and waits until it is ready for
// connections; it fails the test when that doesn't happen in time.
func start(t testing.TB, opts *server.Options) *server.Server {
	t.Helper()

	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("testkit: create nats-server: %v", err)
	}
	srv.Start()
	if !srv.ReadyForConnections(readyTimeout) {
		srv.Shutdown()
		t.Fatalf("testkit: nats-server not ready for connections after %s", readyTimeout)
	}
	return srv
}
