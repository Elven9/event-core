package client_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Elven9/event-core/client"
	"github.com/Elven9/event-core/testkit"
)

// testTimeout bounds every broker call in the tests.
const testTimeout = 5 * time.Second

func TestConnectWithEmptyNameReturnsErrInvalidOption(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	_, err := client.Connect(ctxTimeout(t), client.Config{URL: srv.URL()})
	if !errors.Is(err, client.ErrInvalidOption) {
		t.Fatalf("Connect() error = %v, want ErrInvalidOption", err)
	}
}

func TestConnectWithWebSocketHeadersAndNonWebSocketURLReturnsErrInvalidOption(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	headers := http.Header{"CF-Access-Client-Id": {"id"}}
	tests := []struct {
		name string
		url  string
	}{
		{"nats url", srv.URL()},
		{"default url", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := client.Connect(ctxTimeout(t), client.Config{URL: tt.url, Name: "test", WebSocketHeaders: headers})
			if !errors.Is(err, client.ErrInvalidOption) {
				t.Fatalf("Connect() error = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestConnectWithPingIntervalOutOfRangeReturnsErrInvalidOption(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	for _, d := range []time.Duration{-time.Second, 500 * time.Millisecond, 11 * time.Minute} {
		t.Run(d.String(), func(t *testing.T) {
			t.Parallel()
			_, err := client.Connect(ctxTimeout(t), client.Config{URL: srv.URL(), Name: "test", PingInterval: d})
			if !errors.Is(err, client.ErrInvalidOption) {
				t.Fatalf("Connect() error = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestConnectWithPingIntervalAtRangeBoundsConnects(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	for _, d := range []time.Duration{time.Second, 10 * time.Minute} {
		t.Run(d.String(), func(t *testing.T) {
			t.Parallel()
			conn, err := client.Connect(ctxTimeout(t), client.Config{URL: srv.URL(), Name: "test", PingInterval: d})
			if err != nil {
				t.Fatalf("Connect() error = %v", err)
			}
			_ = conn.Close()
		})
	}
}

func TestConnectToUnresponsiveServerFailsWithinCtxDeadline(t *testing.T) {
	t.Parallel()
	addr := silentListener(t)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	conn, err := client.Connect(ctx, client.Config{URL: "nats://" + addr, Name: "test"})
	elapsed := time.Since(start)

	if err == nil {
		_ = conn.Close()
		t.Fatal("Connect() error = nil, want a connect error")
	}
	// nats.go's own handshake timeout is 2s; returning well before that
	// shows the ctx deadline was honored.
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("Connect() returned after %s, want about the 300ms ctx deadline", elapsed)
	}
}

func TestCloseAfterPushLeavesJobStored(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	stream := createJobsStream(t, srv)
	createEchoConsumer(t, srv)
	conn, err := client.Connect(ctxTimeout(t), client.Config{URL: srv.URL(), Name: "test"})
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	if _, err := client.Push(ctxTimeout(t), conn, echo("hi")); err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if n := streamMsgs(t, stream); n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
}

func ctxTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// connect connects with the client and closes the connection at cleanup.
func connect(t *testing.T, srv *testkit.Server) *client.Conn {
	t.Helper()
	conn, err := client.Connect(ctxTimeout(t), client.Config{URL: srv.URL(), Name: "test-client"})
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// rawConn connects with plain nats.go, to set up and inspect the broker.
func rawConn(t *testing.T, srv *testkit.Server) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return nc, js
}

// createJobsStream creates the JOBS stream as provisioning will, until
// testkit provisions it itself.
func createJobsStream(t *testing.T, srv *testkit.Server) jetstream.Stream {
	t.Helper()
	_, js := rawConn(t, srv)
	stream, err := js.CreateStream(ctxTimeout(t), jetstream.StreamConfig{
		Name:       "JOBS",
		Subjects:   []string{"job.run.>"},
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	return stream
}

// createEchoConsumer creates the consumer worker-default_echo on JOBS,
// which Push checks for before publishing.
func createEchoConsumer(t *testing.T, srv *testkit.Server) {
	t.Helper()
	_, js := rawConn(t, srv)
	_, err := js.CreateConsumer(ctxTimeout(t), "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-default_echo",
		FilterSubject: "job.run.default.echo",
		AckPolicy:     jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
}

// createJobsStreamElsewhere creates a JOBS stream with a
// worker-default_echo consumer whose subjects are not job.run.>, so
// Push finds its consumer but no stream stores the job.
func createJobsStreamElsewhere(t *testing.T, srv *testkit.Server) {
	t.Helper()
	_, js := rawConn(t, srv)
	if _, err := js.CreateStream(ctxTimeout(t), jetstream.StreamConfig{
		Name:     "JOBS",
		Subjects: []string{"elsewhere.>"},
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if _, err := js.CreateConsumer(ctxTimeout(t), "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-default_echo",
		FilterSubject: "elsewhere.echo",
		AckPolicy:     jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("create consumer: %v", err)
	}
}

func streamMsgs(t *testing.T, stream jetstream.Stream) uint64 {
	t.Helper()
	info, err := stream.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return info.State.Msgs
}

// silentListener accepts TCP connections and never speaks NATS, so a
// client handshake hangs. It returns the listen address.
func silentListener(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var (
		mu    sync.Mutex
		conns []net.Conn
		wg    sync.WaitGroup
	)
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return ln.Addr().String()
}
