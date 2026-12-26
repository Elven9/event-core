package testkit_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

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
