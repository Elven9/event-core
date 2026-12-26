package exporter

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/Elven9/event-core/testkit"
)

func TestSlowConsumerDropsAreCounted(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutJetStream())
	nc, err := nats.Connect(srv.URL(), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)

	e := New(slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.pendingMsgs = 1
	block := make(chan struct{})
	t.Cleanup(func() { close(block) }) // runs before nc.Close
	e.handle = func(m *nats.Msg) {
		<-block
		e.Handle(m)
	}
	if err := e.Start(nc); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// The first message blocks the handler and the second fills the
	// pending limit, so NATS drops the rest.
	for range 10 {
		if err := nc.Publish("orders.created", []byte("x")); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		if got := droppedValue(t, e); got >= 8 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dropped_messages_total = %v, want at least 8", droppedValue(t, e))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func droppedValue(t *testing.T, e *Exporter) float64 {
	t.Helper()
	families, err := e.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() == "eventcore_exporter_dropped_messages_total" {
			return f.GetMetric()[0].GetCounter().GetValue()
		}
	}
	return 0
}
