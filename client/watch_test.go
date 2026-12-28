package client_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

// watchQuiet is how long a test waits to be sure no further event comes.
const watchQuiet = 300 * time.Millisecond

func TestWatchDeliversLiveEventsInStreamOrder(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv))
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobStartedEvent, "echo", "job-1")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")
	pub.publish(t, client.JobFailedEvent, "echo", "job-2")
	pub.publish(t, client.JobReviewRequestedEvent, "echo", "job-3")

	want := []client.JobEventType{client.JobStartedEvent, client.JobCompletedEvent, client.JobFailedEvent, client.JobReviewRequestedEvent}
	for i, typ := range want {
		ev := nextEvent(t, events)
		if ev.Seq != uint64(i+1) || ev.Type != typ {
			t.Fatalf("event %d: seq/type = %d/%v, want %d/%v", i, ev.Seq, ev.Type, i+1, typ)
		}
		if ev.ID == "" || ev.Source != "test-publisher" || time.Since(ev.Time) > time.Minute {
			t.Fatalf("event %d: id/source/time = %q/%q/%s, want set/test-publisher/recent", i, ev.ID, ev.Source, ev.Time)
		}
		if got := eventJobID(ev); got != pub.jobIDs[i] {
			t.Fatalf("event %d: job id = %q, want %q", i, got, pub.jobIDs[i])
		}
	}
}

func TestWatchFiltersByKind(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv), client.WatchKind[*eventcoretestv1.EchoJob]())
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobCompletedEvent, "other", "job-1")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-2")
	pub.publish(t, client.JobFailedEvent, "other", "job-3")

	ev := nextEvent(t, events)
	if ev.Seq != 2 || ev.Completed.GetKind() != "echo" {
		t.Fatalf("event seq/kind = %d/%q, want 2/echo", ev.Seq, ev.Completed.GetKind())
	}
	expectNoEvent(t, events)
}

func TestWatchFiltersByType(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv),
		client.WatchTypes(client.JobCompletedEvent, client.JobFailedEvent))
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobStartedEvent, "echo", "job-1")
	pub.publish(t, client.JobCompletedEvent, "other", "job-1")
	pub.publish(t, client.JobStartedEvent, "echo", "job-2")
	pub.publish(t, client.JobFailedEvent, "echo", "job-2")

	for _, want := range []struct {
		seq uint64
		typ client.JobEventType
	}{{2, client.JobCompletedEvent}, {4, client.JobFailedEvent}} {
		ev := nextEvent(t, events)
		if ev.Seq != want.seq || ev.Type != want.typ {
			t.Fatalf("event seq/type = %d/%v, want %d/%v", ev.Seq, ev.Type, want.seq, want.typ)
		}
	}
	expectNoEvent(t, events)
}

func TestWatchTypesReviewRequestedGetsOnlyReviewRequests(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv), client.WatchTypes(client.JobReviewRequestedEvent))
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobStartedEvent, "echo", "job-1")
	pub.publish(t, client.JobReviewRequestedEvent, "echo", "job-1")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-2")
	pub.publish(t, client.JobFailedEvent, "echo", "job-3")

	ev := nextEvent(t, events)
	if ev.Seq != 2 || ev.Type != client.JobReviewRequestedEvent || ev.ReviewRequested.GetJobId() != "job-1" {
		t.Fatalf("event seq/type/job id = %d/%v/%q, want 2/review_requested/job-1", ev.Seq, ev.Type, ev.ReviewRequested.GetJobId())
	}
	expectNoEvent(t, events)
}

func TestWatchSetsOnlyTheBodyMatchingType(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv))
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobStartedEvent, "echo", "job-1")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")
	pub.publish(t, client.JobFailedEvent, "echo", "job-1")
	pub.publish(t, client.JobReviewRequestedEvent, "echo", "job-1")

	for range 4 {
		ev := nextEvent(t, events)
		set := map[client.JobEventType]bool{
			client.JobStartedEvent:         ev.Started != nil,
			client.JobCompletedEvent:       ev.Completed != nil,
			client.JobFailedEvent:          ev.Failed != nil,
			client.JobReviewRequestedEvent: ev.ReviewRequested != nil,
		}
		for typ, isSet := range set {
			if isSet != (typ == ev.Type) {
				t.Fatalf("event of type %v: body for %v set = %v", ev.Type, typ, isSet)
			}
		}
	}
}

func TestWatchFromNowSkipsStoredEvents(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	pub := newEventPublisher(t, srv)
	pub.publish(t, client.JobCompletedEvent, "echo", "old")

	events := watch(t, connectFastReconnect(t, srv), client.FromNow())
	pub.publish(t, client.JobCompletedEvent, "echo", "new")

	if ev := nextEvent(t, events); ev.Seq != 2 {
		t.Fatalf("first event seq = %d, want 2", ev.Seq)
	}
}

func TestWatchFromSeqReplaysStoredEventsThenContinuesLive(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	pub := newEventPublisher(t, srv)
	for _, id := range []string{"job-1", "job-2", "job-3"} {
		pub.publish(t, client.JobCompletedEvent, "echo", id)
	}

	events := watch(t, connectFastReconnect(t, srv), client.FromSeq(2))
	expectSeqs(t, events, 2, 3)
	pub.publish(t, client.JobCompletedEvent, "echo", "job-4")
	expectSeqs(t, events, 4)
}

func TestWatchFromSeqOlderThanStreamStartsAtOldestEvent(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	pub := newEventPublisher(t, srv)
	for _, id := range []string{"job-1", "job-2", "job-3"} {
		pub.publish(t, client.JobCompletedEvent, "echo", id)
	}
	_, js := rawConn(t, srv)
	stream, err := js.Stream(ctxTimeout(t), "JOB_EVENTS")
	if err != nil {
		t.Fatalf("get JOB_EVENTS: %v", err)
	}
	if err := stream.Purge(ctxTimeout(t), jetstream.WithPurgeSequence(3)); err != nil {
		t.Fatalf("purge JOB_EVENTS: %v", err)
	}

	events := watch(t, connectFastReconnect(t, srv), client.FromSeq(1))
	expectSeqs(t, events, 3)
}

func TestWatchFromTimeReplaysEventsFromThatTime(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	pub := newEventPublisher(t, srv)
	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-2")
	time.Sleep(50 * time.Millisecond)
	from := time.Now()
	time.Sleep(50 * time.Millisecond)
	pub.publish(t, client.JobCompletedEvent, "echo", "job-3")
	pub.publish(t, client.JobCompletedEvent, "echo", "job-4")

	events := watch(t, connectFastReconnect(t, srv), client.FromTime(from))
	expectSeqs(t, events, 3, 4)
	expectNoEvent(t, events)
}

func TestWatchAcrossBrokerRestartHasNoGapsOrRepeats(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv))
	pub := newEventPublisher(t, srv)
	for _, id := range []string{"job-1", "job-2", "job-3"} {
		pub.publish(t, client.JobCompletedEvent, "echo", id)
	}
	expectSeqs(t, events, 1, 2, 3)

	srv.Restart(t)
	for _, id := range []string{"job-4", "job-5", "job-6"} {
		pub.publish(t, client.JobCompletedEvent, "echo", id)
	}

	expectSeqs(t, events, 4, 5, 6)
	expectNoEvent(t, events)
}

func TestWatchCallsEachGetEveryEvent(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	conn := connectFastReconnect(t, srv)
	first, second := watch(t, conn), watch(t, conn)
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")
	pub.publish(t, client.JobFailedEvent, "echo", "job-2")

	expectSeqs(t, first, 1, 2)
	expectSeqs(t, second, 1, 2)
}

func TestWatchSkipsEventThatFailsToDecode(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	events := watch(t, connectFastReconnect(t, srv))
	pub := newEventPublisher(t, srv)

	bad := nats.NewMsg("job.completed.echo")
	bad.Header.Set("Ec-Type", "eventcore.v1.JobCompleted")
	bad.Header.Set("Ec-Time", time.Now().UTC().Format(time.RFC3339Nano))
	bad.Data = []byte{0xff, 0xff, 0xff}
	if _, err := pub.js.PublishMsg(ctxTimeout(t), bad); err != nil {
		t.Fatalf("publish undecodable event: %v", err)
	}
	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")

	expectSeqs(t, events, 2)
}

func TestWatchClosesChannelWhenCtxCanceled(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	events, err := client.Watch(ctx, connectFastReconnect(t, srv))
	if err != nil {
		t.Fatalf("Watch() error = %v", err)
	}

	cancel()

	select {
	case _, ok := <-events:
		if ok {
			t.Fatal("received an event, want the channel closed")
		}
	case <-time.After(testTimeout):
		t.Fatal("channel not closed after ctx cancel")
	}
}

func TestWatchWithInvalidOptionReturnsError(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	conn := connectFastReconnect(t, srv)

	tests := []struct {
		name string
		opt  client.WatchOption
		want error
	}{
		{"buffer zero", client.WithBuffer(0), client.ErrInvalidOption},
		{"buffer above 4096", client.WithBuffer(4097), client.ErrInvalidOption},
		{"type zero", client.WatchTypes(0), client.ErrInvalidOption},
		{"type above review_requested", client.WatchTypes(client.JobReviewRequestedEvent + 1), client.ErrInvalidOption},
		{"no types", client.WatchTypes(), client.ErrInvalidOption},
		{"kind of non-job type", client.WatchKind[*eventcorev1.JobStarted](), client.ErrNotAJob},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			events, err := client.Watch(ctxTimeout(t), conn, tt.opt)
			if !errors.Is(err, tt.want) {
				t.Fatalf("Watch() error = %v, want %v", err, tt.want)
			}
			if events != nil {
				t.Fatal("Watch() returned a channel with an error")
			}
		})
	}
}

func TestWatchFullChannelDoesNotBlockWorker(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	conn := connect(t, srv)
	// Nobody reads this channel: after the first event it stays full.
	events := watch(t, conn, client.WithBuffer(1))
	const jobs = 5
	for range jobs {
		if _, err := client.Push(ctxTimeout(t), conn, echo("hi")); err != nil {
			t.Fatalf("Push() error = %v", err)
		}
	}
	deliveries, err := client.Subscribe[*eventcoretestv1.EchoJob](t.Context(), conn)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}

	finished := make(chan error, jobs)
	go func() {
		for range jobs {
			select {
			case d := <-deliveries:
				finished <- d.Done()
			case <-t.Context().Done():
				return
			}
		}
	}()
	for i := range jobs {
		select {
		case err := <-finished:
			if err != nil {
				t.Fatalf("Done() of job %d error = %v", i, err)
			}
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d jobs finished after %s", i, jobs, testTimeout)
		}
	}

	_, js := rawConn(t, srv)
	stream, err := js.Stream(ctxTimeout(t), "JOBS")
	if err != nil {
		t.Fatalf("get JOBS: %v", err)
	}
	if n := streamMsgs(t, stream); n != 0 {
		t.Errorf("JOBS holds %d messages, want 0 (all acked)", n)
	}
	cons, err := js.Consumer(ctxTimeout(t), "JOBS", "worker-default_echo")
	if err != nil {
		t.Fatalf("get consumer worker-default_echo: %v", err)
	}
	info, err := cons.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	if info.NumAckPending != 0 || info.NumPending != 0 {
		t.Errorf("consumer ack pending/pending = %d/%d, want 0/0", info.NumAckPending, info.NumPending)
	}
	// The watch gets its events asynchronously; wait for it to fill up.
	deadline := time.Now().Add(testTimeout)
	for len(events) != cap(events) {
		if time.Now().After(deadline) {
			t.Fatalf("watch channel holds %d of %d events after %s, want it full", len(events), cap(events), testTimeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// connectFastReconnect connects like connect, but reconnects quickly
// so broker restarts don't slow tests down.
func connectFastReconnect(t *testing.T, srv *testkit.Server) *client.Conn {
	t.Helper()
	conn, err := client.Connect(ctxTimeout(t), client.Config{
		URL:           srv.URL(),
		Name:          "test-client",
		ReconnectWait: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// watch starts Watch until the test ends.
func watch(t *testing.T, conn *client.Conn, opts ...client.WatchOption) <-chan client.JobEvent {
	t.Helper()
	events, err := client.Watch(t.Context(), conn, opts...)
	if err != nil {
		t.Fatalf("Watch() error = %v", err)
	}
	return events
}

// eventPublisher publishes job lifecycle events the way workers will,
// with bus.Publish, and remembers their job IDs.
type eventPublisher struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	jobIDs []string
}

func newEventPublisher(t *testing.T, srv *testkit.Server) *eventPublisher {
	t.Helper()
	nc, err := nats.Connect(srv.URL(), nats.ReconnectWait(50*time.Millisecond), nats.MaxReconnects(-1))
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return &eventPublisher{nc: nc, js: js}
}

// publish publishes one event, retrying until the broker accepts it (it
// may be restarting). The event ID is fixed, so retries are deduped.
func (p *eventPublisher) publish(t *testing.T, typ client.JobEventType, kind, jobID string) {
	t.Helper()
	var msg proto.Message
	switch typ {
	case client.JobStartedEvent:
		msg = &eventcorev1.JobStarted{JobId: jobID, Kind: kind, Attempt: 1}
	case client.JobCompletedEvent:
		msg = &eventcorev1.JobCompleted{JobId: jobID, Kind: kind, Attempt: 1}
	case client.JobFailedEvent:
		msg = &eventcorev1.JobFailed{JobId: jobID, Kind: kind, Attempt: 1, Reason: "boom"}
	case client.JobReviewRequestedEvent:
		msg = &eventcorev1.JobReviewRequested{JobId: jobID, Kind: kind, Attempt: 1}
	}
	eventID := typ.String() + "-" + jobID + "-" + kind
	ctx := ctxTimeout(t)
	for {
		_, err := bus.Publish(ctx, p.nc, p.js, "test-publisher", msg, eventID)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("publish %v of %s: %v", typ, jobID, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	p.jobIDs = append(p.jobIDs, jobID)
}

func eventJobID(ev client.JobEvent) string {
	switch ev.Type {
	case client.JobStartedEvent:
		return ev.Started.GetJobId()
	case client.JobCompletedEvent:
		return ev.Completed.GetJobId()
	case client.JobFailedEvent:
		return ev.Failed.GetJobId()
	case client.JobReviewRequestedEvent:
		return ev.ReviewRequested.GetJobId()
	}
	return ""
}

func nextEvent(t *testing.T, events <-chan client.JobEvent) client.JobEvent {
	t.Helper()
	select {
	case ev, ok := <-events:
		if !ok {
			t.Fatal("events channel closed, want an event")
		}
		return ev
	case <-time.After(testTimeout):
		t.Fatal("no event within the test timeout")
	}
	return client.JobEvent{}
}

// expectSeqs receives one event per seq and checks they come in that
// order.
func expectSeqs(t *testing.T, events <-chan client.JobEvent, seqs ...uint64) {
	t.Helper()
	for _, want := range seqs {
		if ev := nextEvent(t, events); ev.Seq != want {
			t.Fatalf("event seq = %d, want %d", ev.Seq, want)
		}
	}
}

func expectNoEvent(t *testing.T, events <-chan client.JobEvent) {
	t.Helper()
	select {
	case ev := <-events:
		t.Fatalf("unexpected event seq %d type %v", ev.Seq, ev.Type)
	case <-time.After(watchQuiet):
	}
}
