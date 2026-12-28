package exporter_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
	"github.com/Elven9/event-core/internal/exporter"
	"github.com/Elven9/event-core/testkit"
)

const testTimeout = 5 * time.Second

const (
	typeJobStarted   = "eventcore.v1.JobStarted"
	typeJobCompleted = "eventcore.v1.JobCompleted"
)

func newExporter() *exporter.Exporter {
	return exporter.New(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// eventMsg builds a message with event-core's headers for ev, as
// bus.Publish would, sent at the given time.
func eventMsg(t *testing.T, subject, source string, ev proto.Message, sent time.Time) *nats.Msg {
	t.Helper()
	body, err := proto.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return rawMsg(subject, string(ev.ProtoReflect().Descriptor().FullName()), source, body, sent)
}

func rawMsg(subject, typ, source string, body []byte, sent time.Time) *nats.Msg {
	m := nats.NewMsg(subject)
	m.Data = body
	m.Header.Set("Ec-Spec", "1")
	m.Header.Set("Ec-Id", "id-1")
	m.Header.Set("Ec-Type", typ)
	m.Header.Set("Ec-Time", sent.UTC().Format(time.RFC3339Nano))
	m.Header.Set("Ec-Source", source)
	return m
}

// counter returns the value of the counter name with exactly labels, 0
// when it doesn't exist yet.
func counter(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	return find(t, reg, name, labels).GetCounter().GetValue()
}

// histogram returns the sample count and sum of the histogram name with
// exactly labels, zeros when it doesn't exist yet.
func histogram(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (uint64, float64) {
	t.Helper()
	h := find(t, reg, name, labels).GetHistogram()
	return h.GetSampleCount(), h.GetSampleSum()
}

// find returns the metric name with exactly labels, or nil.
func find(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	metrics:
		for _, m := range f.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			for _, l := range m.GetLabel() {
				if v, ok := labels[l.GetName()]; !ok || v != l.GetValue() {
					continue metrics
				}
			}
			return m
		}
	}
	return nil
}

// eventually fails the test when cond doesn't hold within testTimeout.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func connect(t *testing.T, url string, opts ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestEventsAreCountedByTypeAndSource(t *testing.T) {
	t.Parallel()
	e := newExporter()
	now := time.Now()
	e.Handle(eventMsg(t, "job.started.echo", "worker", &eventcorev1.JobStarted{Kind: "echo"}, now))
	e.Handle(eventMsg(t, "job.started.echo", "worker", &eventcorev1.JobStarted{Kind: "echo"}, now))
	e.Handle(eventMsg(t, "job.started.echo", "api", &eventcorev1.JobStarted{Kind: "echo"}, now))
	e.Handle(eventMsg(t, "job.completed.echo", "worker", &eventcorev1.JobCompleted{Kind: "echo"}, now))

	tests := []struct {
		typ, source string
		want        float64
	}{
		{typeJobStarted, "worker", 2},
		{typeJobStarted, "api", 1},
		{typeJobCompleted, "worker", 1},
		{typeJobCompleted, "api", 0},
	}
	for _, tt := range tests {
		got := counter(t, e.Registry(), "eventcore_events_total", map[string]string{"type": tt.typ, "source": tt.source})
		if got != tt.want {
			t.Errorf("events_total{type=%q,source=%q} = %v, want %v", tt.typ, tt.source, got, tt.want)
		}
	}
}

func TestEventBytesAreCountedByType(t *testing.T) {
	t.Parallel()
	e := newExporter()
	now := time.Now()
	e.Handle(rawMsg("job.started.echo", typeJobStarted, "a", make([]byte, 10), now))
	e.Handle(rawMsg("job.started.echo", typeJobStarted, "b", make([]byte, 5), now))
	e.Handle(rawMsg("job.completed.echo", typeJobCompleted, "a", make([]byte, 7), now))

	if got := counter(t, e.Registry(), "eventcore_event_bytes_total", map[string]string{"type": typeJobStarted}); got != 15 {
		t.Errorf("event_bytes_total{type=JobStarted} = %v, want 15", got)
	}
	if got := counter(t, e.Registry(), "eventcore_event_bytes_total", map[string]string{"type": typeJobCompleted}); got != 7 {
		t.Errorf("event_bytes_total{type=JobCompleted} = %v, want 7", got)
	}
}

func TestMessageWithoutEcTypeCountsAsUnrecognized(t *testing.T) {
	t.Parallel()
	e := newExporter()
	m := nats.NewMsg("orders.created")
	m.Data = []byte("hello")
	e.Handle(m)

	if got := counter(t, e.Registry(), "eventcore_unrecognized_messages_total", nil); got != 1 {
		t.Errorf("unrecognized_messages_total = %v, want 1", got)
	}
	if n := seriesCount(t, e.Registry(), "eventcore_events_total"); n != 0 {
		t.Errorf("events_total has %d series, want none", n)
	}
}

func TestInternalSubjectsAreNotCounted(t *testing.T) {
	t.Parallel()
	for _, subject := range []string{"$JS.API.STREAM.INFO.JOBS", "$SYS.REQ.SERVER.PING", "_INBOX.abc.def"} {
		t.Run(subject, func(t *testing.T) {
			t.Parallel()
			e := newExporter()
			e.Handle(rawMsg(subject, typeJobStarted, "a", []byte("x"), time.Now()))
			e.Handle(nats.NewMsg(subject)) // no headers at all

			if got := counter(t, e.Registry(), "eventcore_unrecognized_messages_total", nil); got != 0 {
				t.Errorf("unrecognized_messages_total = %v, want 0", got)
			}
			if n := seriesCount(t, e.Registry(), "eventcore_events_total"); n != 0 {
				t.Errorf("events_total has %d series, want none", n)
			}
		})
	}
}

func TestJetStreamConsumerDeliveryIsNotCountedAgain(t *testing.T) {
	t.Parallel()
	e := newExporter()
	m := eventMsg(t, "job.started.echo", "worker", &eventcorev1.JobStarted{Kind: "echo"}, time.Now())
	m.Reply = "$JS.ACK.JOB_EVENTS.watcher.1.7.7.1700000000000000000.0"

	e.Handle(m)

	if n := seriesCount(t, e.Registry(), "eventcore_events_total"); n != 0 {
		t.Errorf("events_total has %d series, want none", n)
	}
	if n := seriesCount(t, e.Registry(), "eventcore_jobs_total"); n != 0 {
		t.Errorf("jobs_total has %d series, want none", n)
	}
}

func TestUnregisteredTypeIsLabelledUnknown(t *testing.T) {
	t.Parallel()
	e := newExporter()
	e.Handle(rawMsg("orders.created", "shop.v1.OrderCreated", "shop", []byte("abc"), time.Now()))

	if got := counter(t, e.Registry(), "eventcore_events_total", map[string]string{"type": "unknown", "source": "shop"}); got != 1 {
		t.Errorf("events_total{type=unknown,source=shop} = %v, want 1", got)
	}
	if got := counter(t, e.Registry(), "eventcore_event_bytes_total", map[string]string{"type": "unknown"}); got != 3 {
		t.Errorf("event_bytes_total{type=unknown} = %v, want 3", got)
	}
}

func TestJobEventsAreCountedByKindPoolAndOutcome(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		subject      string
		ev           proto.Message
		outcome      string
		wantDuration float64 // seconds; negative = no duration observed
	}{
		{
			name:         "started",
			subject:      "job.started.echo",
			ev:           &eventcorev1.JobStarted{Kind: "echo", Pool: "company", Attempt: 1},
			outcome:      "started",
			wantDuration: -1,
		},
		{
			name:         "completed",
			subject:      "job.completed.echo",
			ev:           &eventcorev1.JobCompleted{Kind: "echo", Pool: "company", Duration: durationpb.New(1500 * time.Millisecond)},
			outcome:      "completed",
			wantDuration: 1.5,
		},
		{
			name:         "review requested",
			subject:      "job.review_requested.echo",
			ev:           &eventcorev1.JobReviewRequested{Kind: "echo", Pool: "company", Duration: durationpb.New(2500 * time.Millisecond)},
			outcome:      "review_requested",
			wantDuration: 2.5,
		},
		{
			name:         "failed with retry",
			subject:      "job.failed.echo",
			ev:           &eventcorev1.JobFailed{Kind: "echo", Pool: "company", Duration: durationpb.New(2 * time.Second), WillRetry: true},
			outcome:      "retry",
			wantDuration: 2,
		},
		{
			name:         "failed without retry",
			subject:      "job.failed.echo",
			ev:           &eventcorev1.JobFailed{Kind: "echo", Pool: "company", Duration: durationpb.New(3 * time.Second)},
			outcome:      "failed",
			wantDuration: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newExporter()
			e.Handle(eventMsg(t, tt.subject, "worker", tt.ev, time.Now()))

			labels := map[string]string{"kind": "echo", "pool": "company", "outcome": tt.outcome}
			if got := counter(t, e.Registry(), "eventcore_jobs_total", labels); got != 1 {
				t.Errorf("jobs_total%v = %v, want 1", labels, got)
			}
			count, sum := histogram(t, e.Registry(), "eventcore_job_duration_seconds", labels)
			switch {
			case tt.wantDuration < 0 && count != 0:
				t.Errorf("job_duration_seconds%v has %d samples, want none", labels, count)
			case tt.wantDuration >= 0 && (count != 1 || sum != tt.wantDuration):
				t.Errorf("job_duration_seconds%v = %d samples, sum %v; want 1 sample, sum %v", labels, count, sum, tt.wantDuration)
			}
		})
	}
}

func TestJobEventIsLabelledWithItsPool(t *testing.T) {
	t.Parallel()
	for _, pool := range []string{"company", bus.DefaultPool} {
		t.Run(pool, func(t *testing.T) {
			t.Parallel()
			e := newExporter()
			ev := &eventcorev1.JobCompleted{Kind: "echo", Pool: pool, Duration: durationpb.New(time.Second)}
			e.Handle(eventMsg(t, "job.completed.echo", "worker", ev, time.Now()))

			labels := map[string]string{"kind": "echo", "pool": pool, "outcome": "completed"}
			if got := counter(t, e.Registry(), "eventcore_jobs_total", labels); got != 1 {
				t.Errorf("jobs_total%v = %v, want 1", labels, got)
			}
			if count, _ := histogram(t, e.Registry(), "eventcore_job_duration_seconds", labels); count != 1 {
				t.Errorf("job_duration_seconds%v has %d samples, want 1", labels, count)
			}
			if n := seriesCount(t, e.Registry(), "eventcore_jobs_total"); n != 1 {
				t.Errorf("jobs_total has %d series, want 1", n)
			}
		})
	}
}

func TestUndecodableJobEventIsSkippedForJobMetrics(t *testing.T) {
	t.Parallel()
	e := newExporter()
	e.Handle(rawMsg("job.completed.echo", typeJobCompleted, "worker", []byte{0xff, 0xff, 0xff}, time.Now()))

	if got := counter(t, e.Registry(), "eventcore_events_total", map[string]string{"type": typeJobCompleted, "source": "worker"}); got != 1 {
		t.Errorf("events_total = %v, want 1", got)
	}
	if n := seriesCount(t, e.Registry(), "eventcore_jobs_total"); n != 0 {
		t.Errorf("jobs_total has %d series, want none", n)
	}
}

func TestEventLagIsObservedFromEcTime(t *testing.T) {
	t.Parallel()
	e := newExporter()
	e.Handle(eventMsg(t, "job.started.echo", "worker", &eventcorev1.JobStarted{Kind: "echo"}, time.Now().Add(-2*time.Second)))

	count, sum := histogram(t, e.Registry(), "eventcore_event_lag_seconds", map[string]string{"type": typeJobStarted})
	if count != 1 || sum < 2 || sum > 2+testTimeout.Seconds() {
		t.Errorf("event_lag_seconds = %d samples, sum %v; want 1 sample of about 2s", count, sum)
	}
}

func TestSubscriptionCountsEventsPublishedOnNATS(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	e := newExporter()
	nc := connect(t, srv.URL())
	if err := e.Start(nc); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	pub := connect(t, srv.URL())
	js, err := jetstream.New(pub)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     "JOB_EVENTS",
		Subjects: []string{"job.started.>", "job.completed.>", "job.failed.>"},
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	ev := &eventcorev1.JobCompleted{Kind: "echo", Pool: "company", Duration: durationpb.New(time.Second)}
	if _, err := bus.Publish(ctx, pub, js, "test", ev, ""); err != nil {
		t.Fatalf("publish: %v", err)
	}

	labels := map[string]string{"kind": "echo", "pool": "company", "outcome": "completed"}
	eventually(t, "the completed job to be counted", func() bool {
		return counter(t, e.Registry(), "eventcore_jobs_total", labels) == 1
	})
	if got := counter(t, e.Registry(), "eventcore_events_total", map[string]string{"type": typeJobCompleted, "source": "test"}); got != 1 {
		t.Errorf("events_total = %v, want 1", got)
	}
	// The JetStream API calls and acks travel on $JS.* and _INBOX.*.
	if got := counter(t, e.Registry(), "eventcore_unrecognized_messages_total", nil); got != 0 {
		t.Errorf("unrecognized_messages_total = %v, want 0", got)
	}
}

func TestHealthzIsOKWhenConnected(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutJetStream())
	e := newExporter()
	if err := e.Start(connect(t, srv.URL())); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if rec := get(t, e.Handler(), "/healthz"); rec.Code != http.StatusOK {
		t.Errorf("GET /healthz = %d, want 200", rec.Code)
	}
}

func TestHealthzIsUnavailableAfterConnectionIsLost(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutJetStream())
	e := newExporter()
	nc := connect(t, srv.URL())
	if err := e.Start(nc); err != nil {
		t.Fatalf("Start: %v", err)
	}
	nc.Close()
	if rec := get(t, e.Handler(), "/healthz"); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("GET /healthz = %d, want 503", rec.Code)
	}
}

func TestHealthzIsUnavailableBeforeNATSIsUp(t *testing.T) {
	t.Parallel()
	e := newExporter()
	nc := connect(t, "nats://"+freeAddr(t), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err := e.Start(nc); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if rec := get(t, e.Handler(), "/healthz"); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("GET /healthz = %d, want 503", rec.Code)
	}
}

func TestMetricsEndpointServesAllMetricNames(t *testing.T) {
	t.Parallel()
	e := newExporter()
	now := time.Now()
	e.Handle(eventMsg(t, "job.completed.echo", "worker", &eventcorev1.JobCompleted{Kind: "echo"}, now))
	e.Handle(nats.NewMsg("no.headers"))

	rec := get(t, e.Handler(), "/metrics")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, name := range []string{
		"eventcore_events_total",
		"eventcore_event_bytes_total",
		"eventcore_event_lag_seconds",
		"eventcore_jobs_total",
		"eventcore_job_duration_seconds",
		"eventcore_unrecognized_messages_total",
		"eventcore_exporter_dropped_messages_total",
	} {
		if !strings.Contains(body, "\n"+name) {
			t.Errorf("GET /metrics has no %s", name)
		}
	}
}

func TestRunFailsWhenListenAddressIsInUse(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	cfg := exporter.Config{NATSURL: "nats://" + freeAddr(t), Listen: ln.Addr().String()}
	err = exporter.Run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "listen") {
		t.Errorf("Run = %v, want a listen error", err)
	}
}

// freeAddr returns a local address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// seriesCount returns the number of series of the metric name.
func seriesCount(t *testing.T, reg *prometheus.Registry, name string) int {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() == name {
			return len(f.GetMetric())
		}
	}
	return 0
}
