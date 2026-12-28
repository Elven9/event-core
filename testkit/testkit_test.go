package testkit_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	_ "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1" // registers the echo kind
	"github.com/Elven9/event-core/testkit"
)

func connect(t *testing.T, url string) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect to %s: %v", url, err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func TestRunServerAcceptsPublishAndSubscribe(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	nc := connect(t, srv.URL())

	sub, err := nc.SubscribeSync("testkit.ping")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Publish("testkit.ping", []byte("hello")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	msg, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("next message: %v", err)
	}
	if got := string(msg.Data); got != "hello" {
		t.Errorf("message data = %q, want %q", got, "hello")
	}
}

func TestRunServerURLPointsAtLoopback(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)

	const prefix = "nats://127.0.0.1:"
	if url := srv.URL(); len(url) <= len(prefix) || url[:len(prefix)] != prefix {
		t.Errorf("URL() = %q, want prefix %q and a port", url, prefix)
	}
}

func TestWithoutJetStreamServerRejectsJetStreamCalls(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutJetStream())
	nc := connect(t, srv.URL())
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream handle: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.AccountInfo(ctx); err == nil {
		t.Fatal("AccountInfo succeeded, want an error from a server without JetStream")
	}
}

func TestRestartKeepsJetStreamMessages(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	url := srv.URL()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	js, err := jetstream.New(connect(t, url))
	if err != nil {
		t.Fatalf("jetstream handle: %v", err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     "SCRATCH",
		Subjects: []string{"scratch.>"},
		Storage:  jetstream.FileStorage,
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if _, err := js.Publish(ctx, "scratch.a", []byte("kept")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	srv.Restart(t)

	js, err = jetstream.New(connect(t, url))
	if err != nil {
		t.Fatalf("jetstream handle after restart: %v", err)
	}
	stream, err := js.Stream(ctx, "SCRATCH")
	if err != nil {
		t.Fatalf("stream after restart: %v", err)
	}
	msg, err := stream.GetMsg(ctx, 1)
	if err != nil {
		t.Fatalf("get message after restart: %v", err)
	}
	if got := string(msg.Data); got != "kept" {
		t.Errorf("message data after restart = %q, want %q", got, "kept")
	}
}

func TestRestartKeepsURL(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	url := srv.URL()

	srv.Restart(t)

	if got := srv.URL(); got != url {
		t.Errorf("URL after restart = %q, want %q", got, url)
	}
	connect(t, url)
}

func TestRunServerJobEventsStoresReviewRequested(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	js, err := jetstream.New(connect(t, srv.URL()))
	if err != nil {
		t.Fatalf("jetstream handle: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ack, err := js.Publish(ctx, "job.review_requested.echo", []byte("review"))
	if err != nil {
		t.Fatalf("publish job.review_requested.echo: %v", err)
	}

	if ack.Stream != "JOB_EVENTS" {
		t.Fatalf("stored in stream %q, want JOB_EVENTS", ack.Stream)
	}
	stream, err := js.Stream(ctx, "JOB_EVENTS")
	if err != nil {
		t.Fatalf("stream JOB_EVENTS: %v", err)
	}
	msg, err := stream.GetMsg(ctx, ack.Sequence)
	if err != nil {
		t.Fatalf("get message: %v", err)
	}
	if msg.Subject != "job.review_requested.echo" || string(msg.Data) != "review" {
		t.Errorf("stored message = %s %q, want job.review_requested.echo %q", msg.Subject, msg.Data, "review")
	}
}

func TestRunServerProvisionsStreamsAndConsumers(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	js, err := jetstream.New(connect(t, srv.URL()))
	if err != nil {
		t.Fatalf("jetstream handle: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, name := range []string{"JOBS", "JOB_EVENTS"} {
		if _, err := js.Stream(ctx, name); err != nil {
			t.Fatalf("stream %s: %v", name, err)
		}
	}
	if _, err := js.Consumer(ctx, "JOBS", "worker-default_echo"); err != nil {
		t.Fatalf("consumer worker-default_echo on JOBS: %v", err)
	}
}

func TestWithWebSocketAcceptsWebSocketClients(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithWebSocket())
	url := srv.WebSocketURL()

	const prefix = "ws://127.0.0.1:"
	if len(url) <= len(prefix) || !strings.HasPrefix(url, prefix) {
		t.Fatalf("WebSocketURL() = %q, want prefix %q and a port", url, prefix)
	}
	nc := connect(t, url)
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush over WebSocket: %v", err)
	}
}

func TestWithWebSocketKeepsTCPListener(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithWebSocket())

	if err := connect(t, srv.URL()).Flush(); err != nil {
		t.Fatalf("flush over TCP: %v", err)
	}
}

func TestWebSocketURLWithoutWithWebSocketIsEmpty(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	if url := srv.WebSocketURL(); url != "" {
		t.Errorf("WebSocketURL() = %q, want empty without WithWebSocket", url)
	}
}

func TestRestartKeepsWebSocketURL(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology(), testkit.WithWebSocket())
	url := srv.WebSocketURL()

	srv.Restart(t)

	if got := srv.WebSocketURL(); got != url {
		t.Errorf("WebSocketURL after restart = %q, want %q", got, url)
	}
	if err := connect(t, url).Flush(); err != nil {
		t.Fatalf("flush over WebSocket after restart: %v", err)
	}
}

func TestRunServerProvisionsOnlyDefaultPool(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)

	names := consumerNames(t, srv.URL())

	if !slices.Contains(names, "worker-default_echo") {
		t.Fatalf("consumers = %v, want worker-default_echo", names)
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "worker-default_") {
			t.Fatalf("consumers = %v, want only consumers of pool default", names)
		}
	}
}

func TestWithPoolsAddsPoolConsumers(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithPools("company"))

	names := consumerNames(t, srv.URL())

	for _, want := range []string{"worker-company_echo", "worker-default_echo"} {
		if !slices.Contains(names, want) {
			t.Fatalf("consumers = %v, want %s", names, want)
		}
	}
}

func TestWithPoolsInvalidPoolFailsTestNamingIt(t *testing.T) {
	t.Parallel()
	for _, pools := range [][]string{{"Bad"}, {"dup", "dup"}} {
		ft := &fatalTB{TB: t}
		done := make(chan struct{})
		go func() {
			defer close(done)
			testkit.RunServer(ft, testkit.WithPools(pools...))
		}()
		<-done

		if !strings.Contains(ft.msg, pools[0]) {
			t.Fatalf("RunServer with pools %q: Fatalf message = %q, want one naming %s", pools, ft.msg, pools[0])
		}
	}
}

// fatalTB records the message of Fatalf and stops the goroutine that
// called it, like testing.T, without failing the real test.
type fatalTB struct {
	testing.TB
	msg string
}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// consumerNames lists the consumers on JOBS.
func consumerNames(t *testing.T, url string) []string {
	t.Helper()
	js, err := jetstream.New(connect(t, url))
	if err != nil {
		t.Fatalf("jetstream handle: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := js.Stream(ctx, "JOBS")
	if err != nil {
		t.Fatalf("stream JOBS: %v", err)
	}
	var names []string
	list := stream.ConsumerNames(ctx)
	for name := range list.Name() {
		names = append(names, name)
	}
	if err := list.Err(); err != nil {
		t.Fatalf("list consumers: %v", err)
	}
	return names
}
