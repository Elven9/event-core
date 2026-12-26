// Package testkit starts an embedded nats-server for tests.
//
// It serves event-core's own tests and the tests of repos that import
// event-core. It must never be used in production code paths, and it
// doesn't import package client, so client's own tests can use it.
package testkit

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// readyTimeout is how long RunServer waits for the server to accept
// connections before failing the test.
const readyTimeout = 5 * time.Second

// config holds the settings changed by Options.
type config struct {
	withoutTopology  bool
	withoutJetStream bool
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
		provision(t, s)
	}
	return s
}

// provision creates event-core's streams and consumers on s.
func provision(t testing.TB, s *Server) {
	t.Helper()
	// provisioning: topology.Apply is wired in by the provision task.
	// On failure it must call t.Fatalf with a message containing
	// "provision".
}

// URL returns the client URL of the server, nats://127.0.0.1:<port>.
func (s *Server) URL() string {
	return "nats://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(s.port()))
}

// Restart stops the server and starts it again on the same port with
// the same JetStream store dir, so stored data survives.
func (s *Server) Restart(t testing.TB) {
	t.Helper()

	port := s.port()
	s.srv.Shutdown()
	s.srv.WaitForShutdown()

	opts := s.opts.Clone()
	opts.Port = port
	s.srv = start(t, opts)
}

// port returns the port the server actually listens on.
func (s *Server) port() int {
	return s.srv.Addr().(*net.TCPAddr).Port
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
