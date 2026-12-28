package client_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/internal/topology"
	"github.com/Elven9/event-core/testkit"
)

// testAckWait is the AckWait of the test consumers. It is short so that
// heartbeats and redelivery show up quickly; the heartbeat interval is
// a third of it.
const testAckWait = time.Second

type (
	echoDelivery     = client.Delivery[*eventcoretestv1.EchoJob]
	echoOnceDelivery = client.Delivery[*eventcoretestv1.EchoOnceJob]
)

func TestSubscribeHandsOverJobWithPayloadAndMetadata(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	before := time.Now()
	id, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithAttributes(map[string]string{"corr": "c-1"}))
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	d := receive(t, w.subscribe(t))

	j := d.Job
	if j.ID != id || j.Kind != "echo" || j.Attempt != 1 {
		t.Fatalf("Job id/kind/attempt = %q/%q/%d, want %q/echo/1", j.ID, j.Kind, j.Attempt, id)
	}
	if j.Payload.GetText() != "hi" {
		t.Fatalf("payload text = %q, want hi", j.Payload.GetText())
	}
	if len(j.Attributes) != 1 || j.Attributes["corr"] != "c-1" {
		t.Fatalf("attributes = %v, want corr=c-1", j.Attributes)
	}
	if j.CreatedAt.Before(before.Add(-time.Second)) || j.CreatedAt.After(time.Now()) {
		t.Fatalf("CreatedAt = %s, want about %s", j.CreatedAt, before)
	}
}

func TestSubscribePublishesJobStartedWithAttemptAndWorkerID(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)

	_ = receive(t, w.subscribe(t, client.WithWorkerID("worker-a")))

	var started eventcorev1.JobStarted
	w.waitEvent(t, "job.started.echo", &started)
	if started.GetJobId() != id || started.GetKind() != "echo" || started.GetAttempt() != 1 || started.GetWorkerId() != "worker-a" {
		t.Fatalf("JobStarted = %v, want job_id %s, kind echo, attempt 1, worker_id worker-a", &started, id)
	}
	if started.GetAttributes()["corr"] != "c-1" {
		t.Fatalf("JobStarted attributes = %v, want corr=c-1", started.GetAttributes())
	}
}

func TestDeliveryHeldForThreeAckWaitsIsNotRedelivered(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	// Room for a second delivery, so a redelivery would be handed over.
	ch := w.subscribe(t, client.WithConcurrency(2))
	d := receive(t, ch)

	expectNoDelivery(t, ch, 3*testAckWait)

	if info := w.consumerInfo(t); info.NumRedelivered != 0 {
		t.Fatalf("consumer redelivered %d messages, want 0", info.NumRedelivered)
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}
}

func TestSubscribeKeepsAtMostConcurrencyDeliveriesUnfinished(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	for range 3 {
		w.push(t)
	}
	ch := w.subscribe(t, client.WithConcurrency(2))
	_ = receive(t, ch)
	_ = receive(t, ch)

	expectNoDelivery(t, ch, 2*testAckWait)

	if info := w.consumerInfo(t); info.NumAckPending != 2 {
		t.Fatalf("consumer has %d messages pending ack, want 2 (pulled only when there is room)", info.NumAckPending)
	}
}

func TestSubscribeRejectsJobThatCannotBeDecoded(t *testing.T) {
	t.Parallel()
	wrongType, err := proto.Marshal(&eventcorev1.Job{Id: "job-1", Kind: "echo", PayloadType: "eventcoretest.v1.Other"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	tests := []struct {
		name string
		data []byte
	}{
		{"undecodable job", []byte{0xff, 0xff, 0xff}},
		{"wrong payload type", wrongType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := newWorkerEnv(t, testAckWait, 5)
			if _, err := w.js.Publish(ctxTimeout(t), "job.run.echo", tt.data); err != nil {
				t.Fatalf("publish: %v", err)
			}
			ch := w.subscribe(t)

			var failed eventcorev1.JobFailed
			w.waitEvent(t, "job.failed.echo", &failed)

			if failed.GetWillRetry() || failed.GetReason() == "" {
				t.Fatalf("JobFailed will_retry/reason = %v/%q, want false and a reason", failed.GetWillRetry(), failed.GetReason())
			}
			w.waitJobsEmpty(t)
			expectNoDelivery(t, ch, 200*time.Millisecond)
		})
	}
}

func TestSubscribeWithoutConsumerReturnsErrNoConsumer(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	createJobsStream(t, srv)
	conn := connect(t, srv)

	_, err := client.Subscribe[*eventcoretestv1.EchoJob](ctxTimeout(t), conn)
	if !errors.Is(err, client.ErrNoConsumer) {
		t.Fatalf("Subscribe() error = %v, want ErrNoConsumer", err)
	}
}

func TestSubscribeToNonJobTypeReturnsErrNotAJob(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	conn := connect(t, srv)

	_, err := client.Subscribe[*eventcorev1.JobStarted](ctxTimeout(t), conn)
	if !errors.Is(err, client.ErrNotAJob) {
		t.Fatalf("Subscribe() error = %v, want ErrNotAJob", err)
	}
}

func TestSubscribeWithInvalidOptionReturnsErrInvalidOption(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	tests := []struct {
		name string
		opt  client.SubscribeOption
	}{
		{"concurrency 0", client.WithConcurrency(0)},
		{"concurrency 257", client.WithConcurrency(257)},
		{"zero max run time", client.WithMaxRunTime(0)},
		{"negative shutdown grace", client.WithShutdownGrace(-time.Second)},
		{"empty worker id", client.WithWorkerID("")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := client.Subscribe[*eventcoretestv1.EchoJob](ctxTimeout(t), w.conn, tt.opt)
			if !errors.Is(err, client.ErrInvalidOption) {
				t.Fatalf("Subscribe() error = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestSubscribeReceivesJobsAfterBrokerRestart(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	ch := w.subscribe(t)
	w.push(t)
	if err := receive(t, ch).Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}

	w.srv.Restart(t)
	// The client may still be reconnecting, so the first push can fail.
	deadline := time.Now().Add(testTimeout)
	for {
		_, err := client.Push(ctxTimeout(t), w.conn, echo("after"))
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Push() after restart error = %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	d := receiveWithin(t, ch, 15*time.Second)
	if d.Job.Payload.GetText() != "after" {
		t.Fatalf("payload text = %q, want after", d.Job.Payload.GetText())
	}
}

func TestShutdownAcksDeliveryFinishedWithinGrace(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	ctx, cancel := context.WithCancel(t.Context())
	ch, err := client.Subscribe[*eventcoretestv1.EchoJob](ctx, w.conn, client.WithShutdownGrace(5*time.Second))
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	d := receive(t, ch)

	cancel()
	waitClosed(t, ch)
	if err := d.Done(); err != nil {
		t.Fatalf("Done() after shutdown error = %v, want nil within the grace period", err)
	}

	w.waitJobsEmpty(t)
}

func TestShutdownRedeliversDeliveryNotFinishedWithinGrace(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ctx, cancel := context.WithCancel(t.Context())
	ch, err := client.Subscribe[*eventcoretestv1.EchoJob](ctx, w.conn, client.WithShutdownGrace(200*time.Millisecond))
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	_ = receive(t, ch)

	cancel()
	waitClosed(t, ch)

	d := receive(t, w.subscribe(t))
	if d.Job.ID != id || d.Job.Attempt != 2 {
		t.Fatalf("redelivered job id/attempt = %q/%d, want %q/2", d.Job.ID, d.Job.Attempt, id)
	}
}

// workerEnv is a broker with JOBS, JOB_EVENTS and a worker-<kind>
// consumer (worker-echo unless chosen otherwise) with a test-chosen
// AckWait and MaxDeliver, plus a client connection.
type workerEnv struct {
	srv      *testkit.Server
	conn     *client.Conn
	js       jetstream.JetStream
	jobs     jetstream.Stream
	events   jetstream.Stream
	consumer jetstream.Consumer
}

func newWorkerEnv(t *testing.T, ackWait time.Duration, maxDeliver int) *workerEnv {
	t.Helper()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	return newWorkerEnvOn(t, srv, ackWait, maxDeliver, client.Config{})
}

// newWorkerEnvOn creates the topology on srv with a worker-echo
// consumer and connects with cfg (Name is filled in, and URL and Logger
// when unset).
func newWorkerEnvOn(t *testing.T, srv *testkit.Server, ackWait time.Duration, maxDeliver int, cfg client.Config) *workerEnv {
	t.Helper()
	return newWorkerEnvFor(t, srv, "echo", ackWait, maxDeliver, cfg)
}

// newWorkerEnvFor is newWorkerEnvOn with a worker-<kind> consumer.
func newWorkerEnvFor(t *testing.T, srv *testkit.Server, kind string, ackWait time.Duration, maxDeliver int, cfg client.Config) *workerEnv {
	t.Helper()
	_, js := rawConn(t, srv)
	w := &workerEnv{srv: srv, js: js}
	for _, sc := range topology.Streams() {
		s, err := js.CreateStream(ctxTimeout(t), sc)
		if err != nil {
			t.Fatalf("create stream %s: %v", sc.Name, err)
		}
		switch sc.Name {
		case "JOBS":
			w.jobs = s
		case "JOB_EVENTS":
			w.events = s
		}
	}
	cons, err := js.CreateConsumer(ctxTimeout(t), "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-" + kind,
		FilterSubject: "job.run." + kind,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    maxDeliver,
		MaxAckPending: 1000,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	w.consumer = cons

	if cfg.URL == "" {
		cfg.URL = srv.URL()
	}
	cfg.Name = "test-worker"
	if cfg.ReconnectWait == 0 {
		cfg.ReconnectWait = 100 * time.Millisecond
	}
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

// cutWorkerEnv is a workerEnv whose client connects through a
// cutProxy, so a test can make the server unreachable and bring it back.
type cutWorkerEnv struct {
	*workerEnv
	proxy *cutProxy
	logs  *logRecorder
}

// newCutWorkerEnv is newWorkerEnvFor behind a cutProxy, with a
// testAckWait consumer worker-<kind>, recorded logs and an outbox that
// retries quickly.
func newCutWorkerEnv(t *testing.T, kind string, maxDeliver int) *cutWorkerEnv {
	t.Helper()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	proxy := newCutProxy(t, srv)
	logs := &logRecorder{}
	w := newWorkerEnvFor(t, srv, kind, testAckWait, maxDeliver, client.Config{URL: proxy.URL(), Logger: slog.New(logs)})
	client.SetOutboxLimits(w.conn, fastOutbox)
	return &cutWorkerEnv{workerEnv: w, proxy: proxy, logs: logs}
}

// cut makes the server unreachable and waits until the client notices.
func (w *cutWorkerEnv) cut(t *testing.T) {
	t.Helper()
	w.proxy.cut()
	waitFor(t, "client to see the disconnect", func() bool { return !client.IsConnected(w.conn) })
}

// push pushes an echo job with attribute corr=c-1 and returns its ID.
func (w *workerEnv) push(t *testing.T) string {
	t.Helper()
	id, err := client.Push(ctxTimeout(t), w.conn, echo("hi"), client.WithAttributes(map[string]string{"corr": "c-1"}))
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	return id
}

// subscribe subscribes to echo jobs until the test ends.
func (w *workerEnv) subscribe(t *testing.T, opts ...client.SubscribeOption) <-chan *echoDelivery {
	t.Helper()
	ch, err := client.Subscribe[*eventcoretestv1.EchoJob](t.Context(), w.conn, opts...)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	return ch
}

// pushOnce pushes an echo_once job and returns its ID.
func (w *workerEnv) pushOnce(t *testing.T) string {
	t.Helper()
	id, err := client.Push(ctxTimeout(t), w.conn, &eventcoretestv1.EchoOnceJob{Text: "hi"})
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	return id
}

// subscribeOnce subscribes to echo_once jobs until the test ends.
func (w *workerEnv) subscribeOnce(t *testing.T, opts ...client.SubscribeOption) <-chan *echoOnceDelivery {
	t.Helper()
	ch, err := client.Subscribe[*eventcoretestv1.EchoOnceJob](t.Context(), w.conn, opts...)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	return ch
}

func (w *workerEnv) consumerInfo(t *testing.T) *jetstream.ConsumerInfo {
	t.Helper()
	info, err := w.consumer.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info
}

// waitEvent waits until JOB_EVENTS holds an event on subject and decodes
// the last one into msg.
func (w *workerEnv) waitEvent(t *testing.T, subject string, msg proto.Message) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		raw, err := w.events.GetLastMsgForSubject(ctxTimeout(t), subject)
		if err == nil {
			if err := proto.Unmarshal(raw.Data, msg); err != nil {
				t.Fatalf("decode event on %s: %v", subject, err)
			}
			return
		}
		if !errors.Is(err, jetstream.ErrMsgNotFound) {
			t.Fatalf("get event on %s: %v", subject, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no event on %s after %s", subject, testTimeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// eventCount returns how many events JOB_EVENTS holds on subject.
func (w *workerEnv) eventCount(t *testing.T, subject string) uint64 {
	t.Helper()
	info, err := w.events.Info(ctxTimeout(t), jetstream.WithSubjectFilter(subject))
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return info.State.Subjects[subject]
}

// waitJobsEmpty waits until JOBS holds no message, i.e. the job was
// acked or terminated.
func (w *workerEnv) waitJobsEmpty(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for streamMsgs(t, w.jobs) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("JOBS still holds %d messages after %s", streamMsgs(t, w.jobs), testTimeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func receive[T proto.Message](t *testing.T, ch <-chan *client.Delivery[T]) *client.Delivery[T] {
	t.Helper()
	return receiveWithin(t, ch, testTimeout)
}

func receiveWithin[T proto.Message](t *testing.T, ch <-chan *client.Delivery[T], timeout time.Duration) *client.Delivery[T] {
	t.Helper()
	select {
	case d, ok := <-ch:
		if !ok {
			t.Fatal("delivery channel closed, want a delivery")
		}
		return d
	case <-time.After(timeout):
		t.Fatalf("no delivery after %s", timeout)
		return nil
	}
}

func expectNoDelivery(t *testing.T, ch <-chan *echoDelivery, wait time.Duration) {
	t.Helper()
	select {
	case d, ok := <-ch:
		if ok {
			t.Fatalf("got delivery of job %s attempt %d, want none", d.Job.ID, d.Job.Attempt)
		}
	case <-time.After(wait):
	}
}

func waitClosed(t *testing.T, ch <-chan *echoDelivery) {
	t.Helper()
	select {
	case d, ok := <-ch:
		if ok {
			t.Fatalf("got delivery of job %s, want the channel closed", d.Job.ID)
		}
	case <-time.After(testTimeout):
		t.Fatalf("delivery channel still open after %s", testTimeout)
	}
}

func waitDone(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(testTimeout):
		t.Fatalf("delivery context not canceled after %s", testTimeout)
	}
}
