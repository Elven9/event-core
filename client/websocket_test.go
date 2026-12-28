package client_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/testkit"
)

func TestPushSubscribeDoneOverWebSocket(t *testing.T) {
	t.Parallel()
	w := newWebSocketWorkerEnv(t, testAckWait)
	id := w.push(t)

	d := receive(t, w.subscribe(t))
	if d.Job.ID != id || d.Job.Payload.GetText() != "hi" {
		t.Fatalf("Job id/text = %q/%q, want %q/hi", d.Job.ID, d.Job.Payload.GetText(), id)
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}

	var done eventcorev1.JobCompleted
	w.waitEvent(t, "job.completed.echo", &done)
	if done.GetJobId() != id {
		t.Fatalf("JobCompleted job_id = %q, want %q", done.GetJobId(), id)
	}
	w.waitJobsEmpty(t)
}

func TestWatchOverWebSocketGetsEventsPublishedOverTCP(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithWebSocket())
	events := watch(t, connectWebSocket(t, srv))
	pub := newEventPublisher(t, srv)

	pub.publish(t, client.JobCompletedEvent, "echo", "job-1")

	ev := nextEvent(t, events)
	if ev.Type != client.JobCompletedEvent || eventJobID(ev) != "job-1" {
		t.Fatalf("event type/job id = %v/%q, want %v/job-1", ev.Type, eventJobID(ev), client.JobCompletedEvent)
	}
}

func TestDoneAfterRestartOverWebSocketFinishesJob(t *testing.T) {
	t.Parallel()
	// AckWait outlasts the restart, so the delivery doesn't expire
	// while the server is down.
	w := newWebSocketWorkerEnv(t, 10*time.Second)
	id := w.push(t)
	d := receive(t, w.subscribe(t))

	w.srv.Restart(t)

	if err := d.Done(); err != nil {
		t.Fatalf("Done() after restart error = %v", err)
	}
	var done eventcorev1.JobCompleted
	w.waitEvent(t, "job.completed.echo", &done)
	if done.GetJobId() != id {
		t.Fatalf("JobCompleted job_id = %q, want %q", done.GetJobId(), id)
	}
	w.waitJobsEmpty(t)
}

func TestConnectSendsWebSocketHeadersInUpgradeRequest(t *testing.T) {
	t.Parallel()
	requests := make(chan http.Header, 1)
	// Never answers 101, the way Cloudflare Access rejects a token.
	ts := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		select {
		case requests <- r.Header.Clone():
		default:
		}
		http.Error(rw, "forbidden", http.StatusForbidden)
	}))
	t.Cleanup(ts.Close)

	conn, err := client.Connect(ctxTimeout(t), client.Config{
		URL:  "ws://" + strings.TrimPrefix(ts.URL, "http://"),
		Name: "test",
		WebSocketHeaders: http.Header{
			"CF-Access-Client-Id":     {"id-1"},
			"CF-Access-Client-Secret": {"secret-1"},
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	if err == nil {
		_ = conn.Close()
		t.Fatal("Connect() error = nil, want a connect error for a non-101 answer")
	}

	var h http.Header
	select {
	case h = <-requests:
	case <-time.After(testTimeout):
		t.Fatal("no upgrade request reached the listener")
	}
	if !strings.EqualFold(h.Get("Upgrade"), "websocket") {
		t.Fatalf("Upgrade header = %q, want websocket", h.Get("Upgrade"))
	}
	if got := h.Values("CF-Access-Client-Id"); len(got) != 1 || got[0] != "id-1" {
		t.Fatalf("CF-Access-Client-Id = %v, want [id-1]", got)
	}
	if got := h.Values("CF-Access-Client-Secret"); len(got) != 1 || got[0] != "secret-1" {
		t.Fatalf("CF-Access-Client-Secret = %v, want [secret-1]", got)
	}
}

func TestConnectWithUpperCaseWebSocketSchemeAcceptsHeaders(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology(), testkit.WithWebSocket())
	url := "WS://" + strings.TrimPrefix(srv.WebSocketURL(), "ws://")

	conn, err := client.Connect(ctxTimeout(t), client.Config{
		URL:              url,
		Name:             "test",
		WebSocketHeaders: http.Header{"CF-Access-Client-Id": {"id-1"}},
	})
	if err != nil {
		t.Fatalf("Connect(%q) error = %v", url, err)
	}
	_ = conn.Close()
}

// newWebSocketWorkerEnv is newWorkerEnv on a server with WebSocket, with
// the env's client connection over WebSocket. Setup and inspection stay
// on TCP.
func newWebSocketWorkerEnv(t *testing.T, ackWait time.Duration) *workerEnv {
	t.Helper()
	srv := testkit.RunServer(t, testkit.WithoutTopology(), testkit.WithWebSocket())
	w := newWorkerEnvOn(t, srv, ackWait, 5, client.Config{})
	w.conn = connectWebSocket(t, srv)
	return w
}

// connectWebSocket connects to srv's WebSocket URL, reconnecting
// quickly, and closes the connection at cleanup.
func connectWebSocket(t *testing.T, srv *testkit.Server) *client.Conn {
	t.Helper()
	conn, err := client.Connect(ctxTimeout(t), client.Config{
		URL:           srv.WebSocketURL(),
		Name:          "test-ws",
		ReconnectWait: 100 * time.Millisecond,
		// Deliveries can outlive the test by their shutdown grace; a
		// t-bound logger would panic then.
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("Connect() over WebSocket error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
