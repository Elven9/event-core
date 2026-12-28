package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/testkit"
)

// failedSubject is where the outbox tests' JobFailed events are stored.
const failedSubject = "job.failed.echo"

// fastOutbox shrinks the outbox's waits so retries show up quickly.
var fastOutbox = client.OutboxLimits{
	MinBackoff: 20 * time.Millisecond,
	MaxBackoff: 100 * time.Millisecond,
	AckTimeout: 300 * time.Millisecond,
}

func TestOutboxStoresEventOnFirstTry(t *testing.T) {
	t.Parallel()
	e := newOutboxEnv(t, nil)

	if got := client.OutboxPublish(e.conn, jobFailed("job-1"), "job-1"); got != client.OutboxStored {
		t.Fatalf("OutboxPublish() = %v, want OutboxStored", got)
	}

	if msgs := e.storedFailed(t); len(msgs) != 1 {
		t.Fatalf("JOB_EVENTS holds %d events on %s, want 1", len(msgs), failedSubject)
	}
}

func TestOutboxStoresFailedEventAfterServerComesBackWithSameID(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	proxy := newCutProxy(t, srv)
	e := newOutboxEnvOn(t, srv, proxy.URL())
	var (
		mu  sync.Mutex
		ids []string
	)
	client.WrapOutboxPublisher(e.conn, func(next client.OutboxPublisher) client.OutboxPublisher {
		return func(ctx context.Context, ev proto.Message, id string) error {
			mu.Lock()
			ids = append(ids, id)
			mu.Unlock()
			return next(ctx, ev, id)
		}
	})

	proxy.cut()
	waitFor(t, "client to see the disconnect", func() bool { return !client.IsConnected(e.conn) })
	if got := client.OutboxPublish(e.conn, jobFailed("job-1"), "job-1"); got != client.OutboxQueued {
		t.Fatalf("OutboxPublish() while disconnected = %v, want OutboxQueued", got)
	}
	proxy.restore()
	waitFor(t, "a retry after the reconnect", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(ids) >= 2
	})
	msgs := e.waitStoredFailed(t, 1)

	mu.Lock()
	defer mu.Unlock()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("tries used event IDs %v, want the same ID every time", ids)
		}
	}
	if len(msgs) != 1 {
		t.Fatalf("JOB_EVENTS holds %d events on %s, want 1 (retries deduplicated)", len(msgs), failedSubject)
	}
	h := msgs[0].Header
	if h.Get("Ec-Id") != ids[0] || h.Get("Nats-Msg-Id") != ids[0] {
		t.Fatalf("stored Ec-Id/Nats-Msg-Id = %q/%q, want %q", h.Get("Ec-Id"), h.Get("Nats-Msg-Id"), ids[0])
	}
	if !e.logs.has(slog.LevelWarn, "queued for retry", "job-1") || !e.logs.has(slog.LevelInfo, "queued event stored", "job-1") {
		t.Fatalf("logs = %v, want a Warn line when queued and an Info line when stored", e.logs.lines())
	}
}

func TestOutboxStoresQueuedEventsInOrder(t *testing.T) {
	t.Parallel()
	failing := &atomic.Bool{}
	failing.Store(true)
	e := newOutboxEnv(t, failing)
	var want []string
	for i := range 5 {
		id := fmt.Sprintf("job-%d", i)
		want = append(want, id)
		if got := client.OutboxPublish(e.conn, jobFailed(id), id); got != client.OutboxQueued {
			t.Fatalf("OutboxPublish(%s) = %v, want OutboxQueued", id, got)
		}
	}

	failing.Store(false)
	msgs := e.waitStoredFailed(t, len(want))

	for i, m := range msgs {
		var ev eventcorev1.JobFailed
		if err := proto.Unmarshal(m.Data, &ev); err != nil {
			t.Fatalf("decode event %d: %v", i, err)
		}
		if ev.GetJobId() != want[i] {
			t.Fatalf("event %d has job_id %q, want %q (stored in queue order %v)", i, ev.GetJobId(), want[i], want)
		}
	}
}

func TestOutboxDropsNewEventWhenQueueIsFull(t *testing.T) {
	t.Parallel()
	failing := &atomic.Bool{}
	failing.Store(true)
	e := newOutboxEnv(t, failing)
	client.SetOutboxLimits(e.conn, client.OutboxLimits{MaxQueue: 2, CloseWait: 100 * time.Millisecond})

	var got []client.OutboxResult
	for _, id := range []string{"job-1", "job-2", "job-3"} {
		got = append(got, client.OutboxPublish(e.conn, jobFailed(id), id))
	}

	want := []client.OutboxResult{client.OutboxQueued, client.OutboxQueued, client.OutboxDropped}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("OutboxPublish() results = %v, want %v", got, want)
		}
	}
	if !e.logs.has(slog.LevelError, "queue full", "job-3") {
		t.Fatalf("logs = %v, want an Error line for job-3 dropped because the queue is full", e.logs.lines())
	}
}

func TestOutboxDropsEventOlderThanMaxAge(t *testing.T) {
	t.Parallel()
	failing := &atomic.Bool{}
	failing.Store(true)
	e := newOutboxEnv(t, failing)
	client.SetOutboxLimits(e.conn, client.OutboxLimits{MaxAge: 200 * time.Millisecond})
	if got := client.OutboxPublish(e.conn, jobFailed("job-1"), "job-1"); got != client.OutboxQueued {
		t.Fatalf("OutboxPublish() = %v, want OutboxQueued", got)
	}

	waitFor(t, "an Error line for the too old event", func() bool {
		return e.logs.has(slog.LevelError, "too old", "job-1")
	})

	// The dropped event is no longer queued, so a later success doesn't
	// store it.
	failing.Store(false)
	if err := e.conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if msgs := e.storedFailed(t); len(msgs) != 0 {
		t.Fatalf("JOB_EVENTS holds %d events on %s, want 0", len(msgs), failedSubject)
	}
}

func TestCloseWaitsForOutboxQueueToEmpty(t *testing.T) {
	t.Parallel()
	failing := &atomic.Bool{}
	failing.Store(true)
	e := newOutboxEnv(t, failing)
	if got := client.OutboxPublish(e.conn, jobFailed("job-1"), "job-1"); got != client.OutboxQueued {
		t.Fatalf("OutboxPublish() = %v, want OutboxQueued", got)
	}
	timer := time.AfterFunc(300*time.Millisecond, func() { failing.Store(false) })
	t.Cleanup(func() { timer.Stop() })

	if err := e.conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if msgs := e.storedFailed(t); len(msgs) != 1 {
		t.Fatalf("JOB_EVENTS holds %d events on %s after Close, want 1", len(msgs), failedSubject)
	}
	if got := client.OutboxPublish(e.conn, jobFailed("job-2"), "job-2"); got != client.OutboxDropped {
		t.Fatalf("OutboxPublish() after Close = %v, want OutboxDropped", got)
	}
}

func TestCloseGivesUpOnOutboxQueueAfterCloseWaitAndLogsQueuedEvents(t *testing.T) {
	t.Parallel()
	failing := &atomic.Bool{}
	failing.Store(true)
	e := newOutboxEnv(t, failing)
	const closeWait = 300 * time.Millisecond
	client.SetOutboxLimits(e.conn, client.OutboxLimits{CloseWait: closeWait})
	for _, id := range []string{"job-1", "job-2"} {
		if got := client.OutboxPublish(e.conn, jobFailed(id), id); got != client.OutboxQueued {
			t.Fatalf("OutboxPublish(%s) = %v, want OutboxQueued", id, got)
		}
	}

	start := time.Now()
	err := e.conn.Close()
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if elapsed < closeWait || elapsed > closeWait+2*time.Second {
		t.Fatalf("Close() returned after %s, want about the %s close wait", elapsed, closeWait)
	}
	for _, id := range []string{"job-1", "job-2"} {
		if !e.logs.has(slog.LevelError, "not stored before close", id) {
			t.Fatalf("logs = %v, want an Error line for %s still queued at close", e.logs.lines(), id)
		}
	}
	if err := e.conn.Close(); err != nil {
		t.Fatalf("second Close() error = %v, want nil", err)
	}
}

// outboxEnv is a provisioned broker and a client connection whose logs
// are recorded.
type outboxEnv struct {
	conn   *client.Conn
	events jetstream.Stream
	logs   *logRecorder
}

// newOutboxEnv starts a provisioned broker and connects to it. When
// failing is not nil, every outbox try fails while it is true.
func newOutboxEnv(t *testing.T, failing *atomic.Bool) *outboxEnv {
	t.Helper()
	srv := testkit.RunServer(t)
	e := newOutboxEnvOn(t, srv, srv.URL())
	if failing != nil {
		client.WrapOutboxPublisher(e.conn, func(next client.OutboxPublisher) client.OutboxPublisher {
			return func(ctx context.Context, ev proto.Message, id string) error {
				if failing.Load() {
					return errors.New("test: publish failed")
				}
				return next(ctx, ev, id)
			}
		})
	}
	return e
}

// newOutboxEnvOn connects to url, which leads to the provisioned srv.
func newOutboxEnvOn(t *testing.T, srv *testkit.Server, url string) *outboxEnv {
	t.Helper()
	_, js := rawConn(t, srv)
	events, err := js.Stream(ctxTimeout(t), "JOB_EVENTS")
	if err != nil {
		t.Fatalf("get stream JOB_EVENTS: %v", err)
	}
	logs := &logRecorder{}
	conn, err := client.Connect(ctxTimeout(t), client.Config{
		URL:           url,
		Name:          "test-outbox",
		ReconnectWait: 50 * time.Millisecond,
		Logger:        slog.New(logs),
	})
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client.SetOutboxLimits(conn, fastOutbox)
	return &outboxEnv{conn: conn, events: events, logs: logs}
}

// storedFailed returns the events JOB_EVENTS holds on failedSubject, in
// stream order.
func (e *outboxEnv) storedFailed(t *testing.T) []*jetstream.RawStreamMsg {
	t.Helper()
	info, err := e.events.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	var msgs []*jetstream.RawStreamMsg
	for seq := info.State.FirstSeq; seq != 0 && seq <= info.State.LastSeq; seq++ {
		m, err := e.events.GetMsg(ctxTimeout(t), seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			t.Fatalf("get message %d: %v", seq, err)
		}
		if m.Subject == failedSubject {
			msgs = append(msgs, m)
		}
	}
	return msgs
}

// waitStoredFailed waits until JOB_EVENTS holds at least n events on
// failedSubject and returns them.
func (e *outboxEnv) waitStoredFailed(t *testing.T, n int) []*jetstream.RawStreamMsg {
	t.Helper()
	var msgs []*jetstream.RawStreamMsg
	waitFor(t, fmt.Sprintf("%d events on %s", n, failedSubject), func() bool {
		msgs = e.storedFailed(t)
		return len(msgs) >= n
	})
	return msgs
}

func jobFailed(jobID string) *eventcorev1.JobFailed {
	return &eventcorev1.JobFailed{JobId: jobID, Kind: "echo", Attempt: 1, Reason: "test"}
}

// waitFor polls cond until it holds, failing the test after testTimeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s after %s", what, testTimeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// logRecorder is a slog.Handler that keeps every record. It isn't bound
// to a test, so logging after the test ends is fine.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

// Enabled implements slog.Handler.
func (*logRecorder) Enabled(context.Context, slog.Level) bool { return true }

// Handle implements slog.Handler.
func (l *logRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r.Clone())
	return nil
}

// WithAttrs implements slog.Handler; the attributes are not kept.
func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }

// WithGroup implements slog.Handler; the group is not kept.
func (l *logRecorder) WithGroup(string) slog.Handler { return l }

// has reports whether a record at level has a message containing msg,
// job_id jobID and event_type eventcore.v1.JobFailed.
func (l *logRecorder) has(level slog.Level, msg, jobID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.records {
		if r.Level != level || !strings.Contains(r.Message, msg) {
			continue
		}
		attrs := map[string]string{}
		r.Attrs(func(a slog.Attr) bool {
			attrs[a.Key] = a.Value.String()
			return true
		})
		if attrs["job_id"] == jobID && attrs["event_type"] == "eventcore.v1.JobFailed" {
			return true
		}
	}
	return false
}

// lines returns the records as text, for failure messages.
func (l *logRecorder) lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.records))
	for _, r := range l.records {
		var b strings.Builder
		fmt.Fprintf(&b, "%s %s", r.Level, r.Message)
		r.Attrs(func(a slog.Attr) bool {
			fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
			return true
		})
		out = append(out, b.String())
	}
	return out
}

// cutProxy forwards TCP connections to a server. cut closes them and
// refuses new ones until restore, so the client sees the server go away
// and come back.
type cutProxy struct {
	ln     net.Listener
	target string
	wg     sync.WaitGroup

	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func newCutProxy(t *testing.T, srv *testkit.Server) *cutProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &cutProxy{ln: ln, target: strings.TrimPrefix(srv.URL(), "nats://")}
	p.wg.Go(p.accept)
	t.Cleanup(func() {
		_ = ln.Close()
		p.cut()
		p.wg.Wait()
	})
	return p
}

// URL returns the proxy's client URL.
func (p *cutProxy) URL() string { return "nats://" + p.ln.Addr().String() }

func (p *cutProxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		down := p.down
		p.mu.Unlock()
		if down {
			_ = c.Close()
			continue
		}
		s, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, s)
		p.mu.Unlock()
		p.wg.Go(func() { p.pipe(s, c) })
		p.wg.Go(func() { p.pipe(c, s) })
	}
}

// pipe copies from src to dst and closes both when either side ends.
func (*cutProxy) pipe(dst, src net.Conn) {
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
}

// cut closes every forwarded connection and refuses new ones.
func (p *cutProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// restore accepts new connections again.
func (p *cutProxy) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}
