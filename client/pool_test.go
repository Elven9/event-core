package client_test

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

// testPool is the pool provisioned in addition to "default".
const testPool = "company"

func TestPushWithoutPoolLandsOnDefaultConsumer(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	if _, err := client.Push(ctxTimeout(t), w.conn, echo("hi")); err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	if n := w.pending(t, "worker-default_echo"); n != 1 {
		t.Fatalf("worker-default_echo pending = %d, want 1", n)
	}
	if n := w.pending(t, "worker-company_echo"); n != 0 {
		t.Fatalf("worker-company_echo pending = %d, want 0", n)
	}
}

func TestPushWithPoolLandsOnlyOnThatPoolsConsumer(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	if _, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool(testPool)); err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	if n := w.pending(t, "worker-company_echo"); n != 1 {
		t.Fatalf("worker-company_echo pending = %d, want 1", n)
	}
	if n := w.pending(t, "worker-default_echo"); n != 0 {
		t.Fatalf("worker-default_echo pending = %d, want 0", n)
	}
}

func TestSubscriberOfPoolReceivesOnlyJobsOfThatPool(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)
	defaultCh := w.subscribe(t)
	companyCh := w.subscribe(t, client.WithPool(testPool))

	companyID := w.pushTo(t, testPool)
	defaultID := w.pushTo(t, "default")

	for _, c := range []struct {
		ch       <-chan *echoDelivery
		pool, id string
	}{
		{companyCh, testPool, companyID},
		{defaultCh, "default", defaultID},
	} {
		d := receive(t, c.ch)
		if d.Job.ID != c.id || d.Job.Pool != c.pool {
			t.Fatalf("subscriber of %s got job %s of pool %q, want job %s of pool %s", c.pool, d.Job.ID, d.Job.Pool, c.id, c.pool)
		}
		if err := d.Done(); err != nil {
			t.Fatalf("Done() error = %v", err)
		}
	}
	expectNoDelivery(t, companyCh, 300*time.Millisecond)
	expectNoDelivery(t, defaultCh, 0)
}

func TestPushToUnprovisionedPoolReturnsErrNoConsumerAndPublishesNothing(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	_, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool("nope"))

	if !errors.Is(err, client.ErrNoConsumer) {
		t.Fatalf("Push() error = %v, want ErrNoConsumer", err)
	}
	if n := streamMsgs(t, w.jobs); n != 0 {
		t.Fatalf("JOBS holds %d messages, want 0", n)
	}
}

func TestPushWithInvalidPoolReturnsErrInvalidOptionWithoutContactingServer(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	_, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool("Bad_Name"))

	if !errors.Is(err, client.ErrInvalidOption) {
		t.Fatalf("Push() error = %v, want ErrInvalidOption", err)
	}
	if n := client.ConsumerChecks(w.conn); n != 0 {
		t.Fatalf("consumer checks = %d, want 0", n)
	}
	if n := streamMsgs(t, w.jobs); n != 0 {
		t.Fatalf("JOBS holds %d messages, want 0", n)
	}
}

func TestPushChecksConsumerOncePerPoolAndKindPerConn(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	for range 2 {
		w.pushTo(t, "default")
		w.pushTo(t, testPool)
		if _, err := client.Push(ctxTimeout(t), w.conn, &eventcoretestv1.EchoOnceJob{Text: "hi"}); err != nil {
			t.Fatalf("Push() error = %v", err)
		}
	}

	if n := client.ConsumerChecks(w.conn); n != 3 {
		t.Fatalf("consumer checks = %d, want 3 (default/echo, company/echo, default/echo_once)", n)
	}
	other := connect(t, w.srv)
	if _, err := client.Push(ctxTimeout(t), other, echo("hi")); err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	if n := client.ConsumerChecks(other); n != 1 {
		t.Fatalf("consumer checks of a second Conn = %d, want 1", n)
	}
}

func TestPushChecksAgainAfterConsumerWasMissing(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)
	if _, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool("later")); !errors.Is(err, client.ErrNoConsumer) {
		t.Fatalf("Push() error = %v, want ErrNoConsumer", err)
	}
	if _, err := w.js.CreateConsumer(ctxTimeout(t), "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-later_echo",
		FilterSubject: "job.run.later.echo",
		AckPolicy:     jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("create consumer: %v", err)
	}

	if _, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool("later")); err != nil {
		t.Fatalf("Push() after provisioning error = %v", err)
	}
	if n := w.pending(t, "worker-later_echo"); n != 1 {
		t.Fatalf("worker-later_echo pending = %d, want 1", n)
	}
}

func TestSubscribeToUnprovisionedPoolReturnsErrNoConsumer(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)

	_, err := client.Subscribe[*eventcoretestv1.EchoJob](ctxTimeout(t), w.conn, client.WithPool("nope"))
	if !errors.Is(err, client.ErrNoConsumer) {
		t.Fatalf("Subscribe() error = %v, want ErrNoConsumer", err)
	}
}

func TestLifecycleEventsOfPoolJobCarryPool(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)
	ch := w.subscribe(t, client.WithPool(testPool))
	tests := []struct {
		subject string
		finish  func(d *echoDelivery) error
		event   jobEvent
	}{
		{"job.completed.echo", done, &eventcorev1.JobCompleted{}},
		{"job.review_requested.echo", requestReview, &eventcorev1.JobReviewRequested{}},
		{"job.failed.echo", failBoom, &eventcorev1.JobFailed{}},
	}
	for _, tt := range tests {
		w.pushTo(t, testPool)
		d := receive(t, ch)
		var started eventcorev1.JobStarted
		w.waitEventOf(t, "job.started.echo", d.Job.ID, &started)
		if started.GetPool() != testPool {
			t.Fatalf("JobStarted pool = %q, want %s", started.GetPool(), testPool)
		}
		if err := tt.finish(d); err != nil {
			t.Fatalf("finish with %s error = %v", tt.subject, err)
		}
		w.waitEventOf(t, tt.subject, d.Job.ID, tt.event)
		if got := tt.event.GetPool(); got != testPool {
			t.Fatalf("event on %s pool = %q, want %s", tt.subject, got, testPool)
		}
	}
}

func TestJobFailedAfterMaxRunTimeCarriesPool(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)
	id := w.pushTo(t, testPool)
	d := receive(t, w.subscribe(t, client.WithPool(testPool), client.WithMaxRunTime(300*time.Millisecond)))
	waitDone(t, d.Context())

	var failed eventcorev1.JobFailed
	w.waitEventOf(t, "job.failed.echo", id, &failed)
	if failed.GetReason() != "max run time exceeded" || failed.GetPool() != testPool {
		t.Fatalf("JobFailed reason/pool = %q/%q, want max run time exceeded/%s", failed.GetReason(), failed.GetPool(), testPool)
	}
}

func TestJobFailedOfUndecodableJobCarriesSubscribedPool(t *testing.T) {
	t.Parallel()
	w := newPoolWorkerEnv(t)
	w.subscribe(t, client.WithPool(testPool))
	if _, err := w.js.Publish(ctxTimeout(t), "job.run.company.echo", []byte{0xff}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if failed.GetPool() != testPool {
		t.Fatalf("JobFailed pool = %q, want %s", failed.GetPool(), testPool)
	}
}

func TestJobFailedFromOutboxCarriesPool(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithPools(testPool))
	proxy := newCutProxy(t, srv)
	logs := &logRecorder{}
	w := newPoolWorkerEnvOn(t, srv, client.Config{URL: proxy.URL(), Logger: slog.New(logs)})
	client.SetOutboxLimits(w.conn, fastOutbox)
	id := w.pushTo(t, testPool)
	d := receive(t, w.subscribe(t, client.WithPool(testPool)))
	proxy.cut()
	waitFor(t, "client to see the disconnect", func() bool { return !client.IsConnected(w.conn) })

	if err := d.Fail(errors.New("boom")); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}
	proxy.restore()

	var failed eventcorev1.JobFailed
	w.waitEventOf(t, "job.failed.echo", id, &failed)
	if failed.GetPool() != testPool || failed.GetReason() != "boom" {
		t.Fatalf("JobFailed pool/reason = %q/%q, want %s/boom", failed.GetPool(), failed.GetReason(), testPool)
	}
	if !logs.has(slog.LevelWarn, "queued for retry", id) {
		t.Fatalf("logs = %v, want JobFailed queued in the outbox for retry", logs.lines())
	}
}

// jobEvent is a lifecycle event as decoded by waitEventOf.
type jobEvent interface {
	proto.Message
	GetJobId() string
	GetPool() string
}

// newPoolWorkerEnv starts a server provisioned with the pools default
// and testPool and connects to it.
func newPoolWorkerEnv(t *testing.T) *workerEnv {
	t.Helper()
	return newPoolWorkerEnvOn(t, testkit.RunServer(t, testkit.WithPools(testPool)), client.Config{})
}

// newPoolWorkerEnvOn connects to srv, provisioned with testPool, with
// cfg (Name and ReconnectWait are set, URL and Logger when unset). Its
// consumer is worker-company_echo.
func newPoolWorkerEnvOn(t *testing.T, srv *testkit.Server, cfg client.Config) *workerEnv {
	t.Helper()
	_, js := rawConn(t, srv)
	w := &workerEnv{srv: srv, js: js}
	var err error
	if w.jobs, err = js.Stream(ctxTimeout(t), "JOBS"); err != nil {
		t.Fatalf("JOBS stream: %v", err)
	}
	if w.events, err = js.Stream(ctxTimeout(t), "JOB_EVENTS"); err != nil {
		t.Fatalf("JOB_EVENTS stream: %v", err)
	}
	if w.consumer, err = js.Consumer(ctxTimeout(t), "JOBS", "worker-company_echo"); err != nil {
		t.Fatalf("consumer: %v", err)
	}
	if cfg.URL == "" {
		cfg.URL = srv.URL()
	}
	cfg.Name = "test-worker"
	cfg.ReconnectWait = 100 * time.Millisecond
	if cfg.Logger == nil {
		// Deliveries can outlive the test by their shutdown grace; a
		// t-bound logger would panic then.
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	conn, err := client.Connect(ctxTimeout(t), cfg)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	w.conn = conn
	return w
}

// pushTo pushes an echo job to pool and returns its ID.
func (w *workerEnv) pushTo(t *testing.T, pool string) string {
	t.Helper()
	id, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithPool(pool))
	if err != nil {
		t.Fatalf("Push() to %s error = %v", pool, err)
	}
	return id
}

// pending returns the number of messages of consumer on JOBS not yet
// acked: waiting or delivered.
func (w *workerEnv) pending(t *testing.T, consumer string) uint64 {
	t.Helper()
	c, err := w.js.Consumer(ctxTimeout(t), "JOBS", consumer)
	if err != nil {
		t.Fatalf("consumer %s: %v", consumer, err)
	}
	info, err := c.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("consumer %s info: %v", consumer, err)
	}
	return info.NumPending + uint64(info.NumAckPending)
}

// waitEventOf waits until the last event on subject is of job id and
// decodes it into ev.
func (w *workerEnv) waitEventOf(t *testing.T, subject, id string, ev jobEvent) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		w.waitEvent(t, subject, ev)
		if ev.GetJobId() == id {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no event of job %s on %s after %s", id, subject, testTimeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
