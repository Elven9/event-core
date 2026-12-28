// Package exporter counts event-core's NATS traffic and serves the
// counts as Prometheus metrics (D4, D12).
//
// It reads every message over one plain NATS subscription on ">",
// labels it from its headers and decodes only job lifecycle events.
// Events missed while it is down or too slow are not caught up.
package exporter

import (
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/protobuf/proto"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
)

// Pending limits of the subscription. Messages beyond them are dropped
// by NATS and counted in eventcore_exporter_dropped_messages_total.
const (
	pendingMsgsLimit  = 1_000_000
	pendingBytesLimit = 256 << 20
)

// unknownType labels events whose Ec-Type is not a registered route, so
// the type label stays bounded.
const unknownType = "unknown"

// Values of the outcome label.
const (
	outcomeStarted         = "started"
	outcomeCompleted       = "completed"
	outcomeReviewRequested = "review_requested"
	outcomeRetry           = "retry"
	outcomeFailed          = "failed"
)

var (
	typeJobStarted         = fullName(&eventcorev1.JobStarted{})
	typeJobCompleted       = fullName(&eventcorev1.JobCompleted{})
	typeJobReviewRequested = fullName(&eventcorev1.JobReviewRequested{})
	typeJobFailed          = fullName(&eventcorev1.JobFailed{})
)

func fullName(m proto.Message) string {
	return string(m.ProtoReflect().Descriptor().FullName())
}

// Exporter holds the metrics and the NATS subscription feeding them.
type Exporter struct {
	logger   *slog.Logger
	registry *prometheus.Registry
	types    map[string]bool // Types of bus.Routes()

	events       *prometheus.CounterVec
	eventBytes   *prometheus.CounterVec
	eventLag     *prometheus.HistogramVec
	jobs         *prometheus.CounterVec
	jobDuration  *prometheus.HistogramVec
	unrecognized prometheus.Counter

	nc          atomic.Pointer[nats.Conn]
	sub         atomic.Pointer[nats.Subscription]
	lastDropped atomic.Int64

	// Settings that tests change to provoke slow-consumer drops.
	pendingMsgs, pendingBytes int
	handle                    nats.MsgHandler
}

// New returns an Exporter with its metrics registered in a private
// registry. It counts nothing until Start.
func New(logger *slog.Logger) *Exporter {
	e := &Exporter{
		logger:       logger,
		registry:     prometheus.NewRegistry(),
		types:        make(map[string]bool),
		pendingMsgs:  pendingMsgsLimit,
		pendingBytes: pendingBytesLimit,
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventcore_events_total",
			Help: "Events seen, by Ec-Type and Ec-Source.",
		}, []string{"type", "source"}),
		eventBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventcore_event_bytes_total",
			Help: "Body bytes of the events seen, by Ec-Type.",
		}, []string{"type"}),
		eventLag: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventcore_event_lag_seconds",
			Help:    "Receive time minus Ec-Time; depends on clocks being in sync.",
			Buckets: []float64{0.001, 0.01, 0.1, 1, 10, 60},
		}, []string{"type"}),
		jobs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventcore_jobs_total",
			Help: "Job lifecycle events, by kind, pool and outcome.",
		}, []string{"kind", "pool", "outcome"}),
		jobDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventcore_job_duration_seconds",
			Help:    "Duration of finished job attempts, by kind, pool and outcome.",
			Buckets: []float64{0.1, 1, 10, 60, 300, 900, 3600},
		}, []string{"kind", "pool", "outcome"}),
		unrecognized: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "eventcore_unrecognized_messages_total",
			Help: "Messages without a readable Ec-Type/Ec-Time header.",
		}),
	}
	e.handle = e.Handle
	for _, r := range bus.Routes() {
		e.types[r.Type] = true
	}
	dropped := prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "eventcore_exporter_dropped_messages_total",
		Help: "Messages NATS dropped because the exporter was too slow.",
	}, e.dropped)
	e.registry.MustRegister(e.events, e.eventBytes, e.eventLag, e.jobs, e.jobDuration, e.unrecognized, dropped)
	return e
}

// Registry returns the registry holding the exporter's metrics.
func (e *Exporter) Registry() *prometheus.Registry { return e.registry }

// Start subscribes to all subjects on nc with the exporter's pending
// limits. nc may still be connecting: the subscription is sent once the
// connection is up and again after each reconnect.
func (e *Exporter) Start(nc *nats.Conn) error {
	sub, err := nc.Subscribe(">", e.handle)
	if err != nil {
		return fmt.Errorf("exporter: subscribe to >: %w", err)
	}
	if err := sub.SetPendingLimits(e.pendingMsgs, e.pendingBytes); err != nil {
		_ = sub.Unsubscribe()
		return fmt.Errorf("exporter: set pending limits: %w", err)
	}
	e.sub.Store(sub)
	e.nc.Store(nc)
	return nil
}

// Handle counts one message. Subjects starting with "$" or "_INBOX."
// are NATS internals and are skipped. So are JetStream consumer
// deliveries, recognized by their "$JS.ACK." reply subject: they reach
// the subscription on > through the consumer's inbox but keep the
// original subject, and the event was already counted when published.
func (e *Exporter) Handle(m *nats.Msg) {
	received := time.Now()
	if strings.HasPrefix(m.Subject, "$") || strings.HasPrefix(m.Subject, "_INBOX.") ||
		strings.HasPrefix(m.Reply, "$JS.ACK.") {
		return
	}
	meta, err := bus.ReadMeta(m)
	if err != nil {
		e.unrecognized.Inc()
		return
	}
	typ := meta.Type
	if !e.types[typ] {
		typ = unknownType
	}
	e.events.WithLabelValues(typ, meta.Source).Inc()
	e.eventBytes.WithLabelValues(typ).Add(float64(len(m.Data)))
	// A negative lag only means skewed clocks; it is observed as 0.
	e.eventLag.WithLabelValues(typ).Observe(max(received.Sub(meta.Time), 0).Seconds())

	switch meta.Type {
	case typeJobStarted:
		var ev eventcorev1.JobStarted
		if e.decode(m, meta, &ev) {
			e.jobs.WithLabelValues(ev.GetKind(), ev.GetPool(), outcomeStarted).Inc()
		}
	case typeJobCompleted:
		var ev eventcorev1.JobCompleted
		if e.decode(m, meta, &ev) {
			e.jobFinished(ev.GetKind(), ev.GetPool(), outcomeCompleted, ev.GetDuration().AsDuration())
		}
	case typeJobReviewRequested:
		var ev eventcorev1.JobReviewRequested
		if e.decode(m, meta, &ev) {
			e.jobFinished(ev.GetKind(), ev.GetPool(), outcomeReviewRequested, ev.GetDuration().AsDuration())
		}
	case typeJobFailed:
		var ev eventcorev1.JobFailed
		if e.decode(m, meta, &ev) {
			outcome := outcomeFailed
			if ev.GetWillRetry() {
				outcome = outcomeRetry
			}
			e.jobFinished(ev.GetKind(), ev.GetPool(), outcome, ev.GetDuration().AsDuration())
		}
	}
}

func (e *Exporter) decode(m *nats.Msg, meta bus.Meta, ev proto.Message) bool {
	if err := proto.Unmarshal(m.Data, ev); err != nil {
		e.logger.Warn("skipping undecodable job event",
			"subject", m.Subject, "type", meta.Type, "id", meta.ID, "err", err)
		return false
	}
	return true
}

// jobFinished counts a finished job attempt and observes its duration.
// The pool label is taken from the event as is: the client always sets
// it and the pool name pattern keeps its cardinality bounded.
func (e *Exporter) jobFinished(kind, pool, outcome string, d time.Duration) {
	e.jobs.WithLabelValues(kind, pool, outcome).Inc()
	e.jobDuration.WithLabelValues(kind, pool, outcome).Observe(d.Seconds())
}

// dropped reads the slow-consumer drop count of the subscription. It
// keeps the last value once the subscription is closed, so the counter
// never goes down.
func (e *Exporter) dropped() float64 {
	if sub := e.sub.Load(); sub != nil {
		if n, err := sub.Dropped(); err == nil {
			e.lastDropped.Store(int64(n))
		}
	}
	return float64(e.lastDropped.Load())
}

// Handler serves GET /metrics and GET /healthz. /healthz answers 200
// while the connection given to Start is up and 503 otherwise.
func (e *Exporter) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(e.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if nc := e.nc.Load(); nc == nil || !nc.IsConnected() {
			http.Error(w, "not connected to NATS", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintln(w, "ok")
	})
	return mux
}
