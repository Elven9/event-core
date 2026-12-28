package main

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Elven9/event-core/internal/topology"
)

// createOldJobEvents creates JOB_EVENTS as defined before
// job.review_requested.> was added: the current config with the old
// three subjects.
func createOldJobEvents(t *testing.T, url string) {
	t.Helper()
	cfg := jetstream.StreamConfig{}
	for _, s := range topology.Streams() {
		if s.Name == "JOB_EVENTS" {
			cfg = s
		}
	}
	if cfg.Name == "" {
		t.Fatal("topology.Streams() has no JOB_EVENTS")
	}
	cfg.Subjects = []string{"job.started.>", "job.completed.>", "job.failed.>"}
	createStreamConfig(t, url, cfg)
}

func createStream(t *testing.T, url, name string) {
	t.Helper()
	createStreamConfig(t, url, jetstream.StreamConfig{Name: name, Subjects: []string{"extra.>"}})
}

func createStreamConfig(t *testing.T, url string, cfg jetstream.StreamConfig) {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, cfg); err != nil {
		t.Fatalf("create stream %s: %v", cfg.Name, err)
	}
}
