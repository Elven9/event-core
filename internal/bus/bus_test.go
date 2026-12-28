package bus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

const testTimeout = 5 * time.Second

func TestFillSubjectReplacesPlaceholdersAndValidatesTokens(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		template string
		msg      proto.Message
		want     string
		wantErr  string // empty means success
	}{
		{
			name:     "valid value",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "send_email-2"},
			want:     "job.run.send_email-2",
		},
		{
			name:     "placeholder in the middle",
			template: "job.{kind}.x",
			msg:      &eventcorev1.Job{Kind: "echo"},
			want:     "job.echo.x",
		},
		{
			name:     "only literal tokens",
			template: "a.b_c.d-e",
			msg:      &eventcorev1.Job{},
			want:     "a.b_c.d-e",
		},
		{
			name:     "empty value",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{},
			wantErr:  "does not match",
		},
		{
			name:     "value with dot",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "a.b"},
			wantErr:  "does not match",
		},
		{
			name:     "single-token wildcard value",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "*"},
			wantErr:  "does not match",
		},
		{
			name:     "full wildcard value",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: ">"},
			wantErr:  "does not match",
		},
		{
			name:     "uppercase value",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "Echo"},
			wantErr:  "does not match",
		},
		{
			name:     "value starting with underscore",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "_echo"},
			wantErr:  "does not match",
		},
		{
			name:     "value of 63 characters",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: strings.Repeat("a", 63)},
			want:     "job.run." + strings.Repeat("a", 63),
		},
		{
			name:     "value too long",
			template: "job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: strings.Repeat("a", 64)},
			wantErr:  "does not match",
		},
		{
			name:     "non-string field",
			template: "job.{attempt}",
			msg:      &eventcorev1.JobStarted{Attempt: 1},
			wantErr:  "does not name a top-level string field",
		},
		{
			name:     "map field",
			template: "job.{attributes}",
			msg:      &eventcorev1.JobStarted{},
			wantErr:  "does not name a top-level string field",
		},
		{
			name:     "missing field",
			template: "job.{missing}",
			msg:      &eventcorev1.Job{},
			wantErr:  "does not name a top-level string field",
		},
		{
			name:     "uppercase literal token",
			template: "Job.run.{kind}",
			msg:      &eventcorev1.Job{Kind: "echo"},
			wantErr:  "literal token",
		},
		{
			name:     "wildcard literal token",
			template: "job.*",
			msg:      &eventcorev1.Job{},
			wantErr:  "literal token",
		},
		{
			name:     "empty literal token",
			template: "job..{kind}",
			msg:      &eventcorev1.Job{Kind: "echo"},
			wantErr:  "literal token",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := bus.FillSubject(tt.template, tt.msg.ProtoReflect())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("fillSubject() = %q, %v, want error containing %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("fillSubject() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("fillSubject() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFillSubjectRejectsJobWithoutPool(t *testing.T) {
	t.Parallel()
	job := &eventcorev1.Job{Kind: "echo"}
	if got, err := bus.FillSubject(jobRoute(t).Subject, job.ProtoReflect()); err == nil {
		t.Fatalf("fillSubject() = %q, nil, want an error for the empty pool", got)
	}
}

func TestValidatePoolAcceptsOnlyLowercaseNamesUpTo32Bytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		pool    string
		wantErr bool
	}{
		{"default", false},
		{"company", false},
		{"dev-2", false},
		{strings.Repeat("a", 32), false},
		{"", true},
		{"Company", true},
		{"a_b", true},
		{"-a", true},
		{"a.b", true},
		{strings.Repeat("a", 33), true},
	}
	for _, tt := range tests {
		err := bus.ValidatePool(tt.pool)
		if (err != nil) != tt.wantErr {
			t.Errorf("ValidatePool(%q) error = %v, want error %t", tt.pool, err, tt.wantErr)
		}
	}
}

func TestConsumerNameJoinsPoolAndKind(t *testing.T) {
	t.Parallel()
	if got, want := bus.ConsumerName("company", "code_implementation"), "worker-company_code_implementation"; got != want {
		t.Fatalf("ConsumerName() = %q, want %q", got, want)
	}
}

func TestJobSubjectMatchesJobRoute(t *testing.T) {
	t.Parallel()
	got := bus.JobSubject("company", "code_implementation")
	if want := "job.run.company.code_implementation"; got != want {
		t.Fatalf("JobSubject() = %q, want %q", got, want)
	}
	job := &eventcorev1.Job{Kind: "code_implementation", Pool: "company"}
	filled, err := bus.FillSubject(jobRoute(t).Subject, job.ProtoReflect())
	if err != nil {
		t.Fatalf("fillSubject() error = %v", err)
	}
	if filled != got {
		t.Fatalf("JobSubject() = %q, but a Job is published on %q", got, filled)
	}
}

// jobRoute returns the registered route of eventcore.v1.Job.
func jobRoute(t *testing.T) bus.Route {
	t.Helper()
	for _, r := range bus.Routes() {
		if r.Type == "eventcore.v1.Job" {
			return r
		}
	}
	t.Fatal("no route for eventcore.v1.Job")
	return bus.Route{}
}

func TestRoutesListsJobEvents(t *testing.T) {
	t.Parallel()
	want := []bus.Route{
		{Type: "eventcore.v1.Job", Subject: "job.run.{pool}.{kind}", Stream: "JOBS"},
		{Type: "eventcore.v1.JobCompleted", Subject: "job.completed.{kind}", Stream: "JOB_EVENTS"},
		{Type: "eventcore.v1.JobFailed", Subject: "job.failed.{kind}", Stream: "JOB_EVENTS"},
		{Type: "eventcore.v1.JobReviewRequested", Subject: "job.review_requested.{kind}", Stream: "JOB_EVENTS"},
		{Type: "eventcore.v1.JobStarted", Subject: "job.started.{kind}", Stream: "JOB_EVENTS"},
	}
	got := bus.Routes()
	if len(got) != len(want) {
		t.Fatalf("Routes() = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Routes()[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestJobKindsContainsEchoWithDefaultMaxAttempts(t *testing.T) {
	t.Parallel()
	_ = eventcoretestv1.File_eventcoretest_v1_echo_proto
	want := bus.JobKind{Kind: "echo", PayloadType: "eventcoretest.v1.EchoJob", MaxAttempts: 5}
	for _, k := range bus.JobKinds() {
		if k.Kind == want.Kind {
			if k != want {
				t.Fatalf("JobKinds() echo = %+v, want %+v", k, want)
			}
			return
		}
	}
	t.Fatalf("JobKinds() = %+v, want it to contain %+v", bus.JobKinds(), want)
}

func TestJobKindsContainsAgentJobKinds(t *testing.T) {
	t.Parallel()
	want := []bus.JobKind{
		{Kind: "code_implementation", PayloadType: "eventcore.v1.CodeImplementationJob", MaxAttempts: 1},
		{Kind: "research", PayloadType: "eventcore.v1.ResearchJob", MaxAttempts: 5},
	}
	got := make(map[string]bus.JobKind)
	for _, k := range bus.JobKinds() {
		got[k.Kind] = k
	}
	for _, w := range want {
		if k, ok := got[w.Kind]; !ok || k != w {
			t.Fatalf("JobKinds() %s = %+v (found %v), want %+v", w.Kind, k, ok, w)
		}
	}
}

func TestJobKindsHasNoKindForPiAgentOptions(t *testing.T) {
	t.Parallel()
	_ = eventcorev1.File_eventcore_v1_pi_agent_proto
	for _, k := range bus.JobKinds() {
		if k.PayloadType == "eventcore.v1.PiAgentOptions" {
			t.Fatalf("JobKinds() contains %+v, want no kind for PiAgentOptions", k)
		}
	}
}

func TestKindOfReturnsEchoKind(t *testing.T) {
	t.Parallel()
	got, err := bus.KindOf(&eventcoretestv1.EchoJob{})
	if err != nil {
		t.Fatalf("KindOf() error = %v", err)
	}
	if want := (bus.JobKind{Kind: "echo", PayloadType: "eventcoretest.v1.EchoJob", MaxAttempts: 5}); got != want {
		t.Fatalf("KindOf() = %+v, want %+v", got, want)
	}
}

func TestKindOfNonJobReturnsErrNotAJob(t *testing.T) {
	t.Parallel()
	_, err := bus.KindOf(&eventcorev1.JobStarted{})
	if !errors.Is(err, bus.ErrNotAJob) {
		t.Fatalf("KindOf() error = %v, want ErrNotAJob", err)
	}
}

func TestPublishNonEventReturnsErrNotAnEvent(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	_, err := bus.Publish(ctxTimeout(t), nc, js, "test", &eventcoretestv1.EchoJob{Text: "hi"}, "")
	if !errors.Is(err, bus.ErrNotAnEvent) {
		t.Fatalf("Publish() error = %v, want ErrNotAnEvent", err)
	}
}

func TestPublishStoredEventLandsInStreamWithHeaders(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	stream := createJobsStream(t, js)
	job := &eventcorev1.Job{Id: "job-1", Kind: "echo", PayloadType: "eventcoretest.v1.EchoJob", Pool: bus.DefaultPool}

	meta, err := bus.Publish(ctxTimeout(t), nc, js, "test-source", job, "")
	if err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	raw, err := stream.GetMsg(ctxTimeout(t), 1)
	if err != nil {
		t.Fatalf("GetMsg() error = %v", err)
	}
	if raw.Subject != "job.run.default.echo" {
		t.Fatalf("subject = %q, want job.run.default.echo", raw.Subject)
	}
	h := raw.Header
	if got := h.Get("Ec-Spec"); got != "1" {
		t.Fatalf("Ec-Spec = %q, want 1", got)
	}
	if got := h.Get("Ec-Type"); got != "eventcore.v1.Job" {
		t.Fatalf("Ec-Type = %q, want eventcore.v1.Job", got)
	}
	if got := h.Get("Ec-Source"); got != "test-source" {
		t.Fatalf("Ec-Source = %q, want test-source", got)
	}
	if id := h.Get("Ec-Id"); id == "" || id != meta.ID || h.Get("Nats-Msg-Id") != id {
		t.Fatalf("Ec-Id = %q, Nats-Msg-Id = %q, meta.ID = %q; want all equal and set", id, h.Get("Nats-Msg-Id"), meta.ID)
	}
	if got, want := h.Get("Ec-Time"), meta.Time.Format(time.RFC3339Nano); got != want || !strings.HasSuffix(got, "Z") {
		t.Fatalf("Ec-Time = %q, want %q in UTC", got, want)
	}
	var decoded eventcorev1.Job
	if err := proto.Unmarshal(raw.Data, &decoded); err != nil || !proto.Equal(&decoded, job) {
		t.Fatalf("body = %v (err %v), want %v", &decoded, err, job)
	}

	read, err := bus.ReadMeta(&nats.Msg{Subject: raw.Subject, Header: raw.Header, Data: raw.Data})
	if err != nil {
		t.Fatalf("ReadMeta() error = %v", err)
	}
	if read.ID != meta.ID || read.Type != meta.Type || read.Source != meta.Source ||
		read.Subject != meta.Subject || !read.Time.Equal(meta.Time) {
		t.Fatalf("ReadMeta() = %+v, want %+v", read, meta)
	}
}

func TestPublishGeneratesUUIDv7WhenIDEmpty(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	createJobsStream(t, js)
	meta, err := bus.Publish(ctxTimeout(t), nc, js, "test", &eventcorev1.Job{Kind: "echo", Pool: bus.DefaultPool}, "")
	if err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if len(meta.ID) != 36 || meta.ID[14] != '7' {
		t.Fatalf("meta.ID = %q, want a UUIDv7", meta.ID)
	}
}

func TestPublishWithSameIDStoresOnce(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	stream := createJobsStream(t, js)
	job := &eventcorev1.Job{Id: "job-1", Kind: "echo", Pool: bus.DefaultPool}

	for range 2 {
		if _, err := bus.Publish(ctxTimeout(t), nc, js, "test", job, "job-1"); err != nil {
			t.Fatalf("Publish() error = %v", err)
		}
	}

	info, err := stream.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("Info() error = %v", err)
	}
	if info.State.Msgs != 1 {
		t.Fatalf("stream holds %d messages, want 1", info.State.Msgs)
	}
}

func TestPublishInvalidSubjectValuePublishesNothing(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	stream := createJobsStream(t, js)

	if _, err := bus.Publish(ctxTimeout(t), nc, js, "test", &eventcorev1.Job{Kind: "Bad.Kind", Pool: bus.DefaultPool}, ""); err == nil {
		t.Fatal("Publish() error = nil, want an error")
	}

	info, err := stream.Info(ctxTimeout(t))
	if err != nil {
		t.Fatalf("Info() error = %v", err)
	}
	if info.State.Msgs != 0 {
		t.Fatalf("stream holds %d messages, want 0", info.State.Msgs)
	}
}

func TestPublishWithoutStreamReturnsErrNoStreamResponse(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	_, err := bus.Publish(ctxTimeout(t), nc, js, "test", &eventcorev1.Job{Kind: "echo", Pool: bus.DefaultPool}, "")
	if !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Fatalf("Publish() error = %v, want jetstream.ErrNoStreamResponse", err)
	}
}

func TestPublishPlainEventUsesCoreNATSWithoutMsgID(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	sub := subscribe(t, nc, "job.started.echo")
	route := bus.Route{Type: "eventcore.v1.JobStarted", Subject: "job.started.{kind}"}
	ev := &eventcorev1.JobStarted{JobId: "job-1", Kind: "echo", Attempt: 1}

	meta, err := bus.PublishRoute(ctxTimeout(t), nc, js, route, "test", ev, "")
	if err != nil {
		t.Fatalf("publish() error = %v", err)
	}

	m, err := sub.NextMsg(testTimeout)
	if err != nil {
		t.Fatalf("NextMsg() error = %v", err)
	}
	if got := m.Header.Get("Nats-Msg-Id"); got != "" {
		t.Fatalf("Nats-Msg-Id = %q, want unset", got)
	}
	read, err := bus.ReadMeta(m)
	if err != nil {
		t.Fatalf("ReadMeta() error = %v", err)
	}
	if read.ID != meta.ID || read.Type != meta.Type || read.Source != meta.Source ||
		read.Subject != "job.started.echo" || !read.Time.Equal(meta.Time) {
		t.Fatalf("ReadMeta() = %+v, want %+v", read, meta)
	}
}

func TestPublishSetsTraceparentWhenContextHasSpan(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	sub := subscribe(t, nc, "job.started.echo")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36},
		SpanID:     trace.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(ctxTimeout(t), sc)

	if _, err := bus.PublishRoute(ctx, nc, js, plainStarted(), "test", &eventcorev1.JobStarted{Kind: "echo"}, ""); err != nil {
		t.Fatalf("publish() error = %v", err)
	}

	m, err := sub.NextMsg(testTimeout)
	if err != nil {
		t.Fatalf("NextMsg() error = %v", err)
	}
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if got := m.Header.Get("traceparent"); got != want {
		t.Fatalf("traceparent = %q, want %q", got, want)
	}
}

func TestPublishOmitsTraceparentWithoutSpan(t *testing.T) {
	t.Parallel()
	nc, js := connect(t, testkit.RunServer(t, testkit.WithoutTopology()))
	sub := subscribe(t, nc, "job.started.echo")

	if _, err := bus.PublishRoute(ctxTimeout(t), nc, js, plainStarted(), "test", &eventcorev1.JobStarted{Kind: "echo"}, ""); err != nil {
		t.Fatalf("publish() error = %v", err)
	}

	m, err := sub.NextMsg(testTimeout)
	if err != nil {
		t.Fatalf("NextMsg() error = %v", err)
	}
	if _, ok := m.Header["traceparent"]; ok {
		t.Fatalf("traceparent = %q, want unset", m.Header.Get("traceparent"))
	}
}

func TestReadMetaRejectsInvalidHeaders(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		header nats.Header
	}{
		{name: "missing Ec-Type", header: nats.Header{"Ec-Time": {"2026-12-26T10:00:00.123456789Z"}}},
		{name: "missing Ec-Time", header: nats.Header{"Ec-Type": {"eventcore.v1.Job"}}},
		{name: "unparsable Ec-Time", header: nats.Header{"Ec-Type": {"eventcore.v1.Job"}, "Ec-Time": {"yesterday"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := bus.ReadMeta(&nats.Msg{Subject: "job.run.echo", Header: tt.header}); err == nil {
				t.Fatal("ReadMeta() error = nil, want an error")
			}
		})
	}
}

func plainStarted() bus.Route {
	return bus.Route{Type: "eventcore.v1.JobStarted", Subject: "job.started.{kind}"}
}

func ctxTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func connect(t *testing.T, srv *testkit.Server) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return nc, js
}

// createJobsStream creates the JOBS stream as provisioning will, until
// testkit provisions it itself.
func createJobsStream(t *testing.T, js jetstream.JetStream) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(ctxTimeout(t), jetstream.StreamConfig{
		Name:       "JOBS",
		Subjects:   []string{"job.run.>"},
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	return stream
}

func subscribe(t *testing.T, nc *nats.Conn, subject string) *nats.Subscription {
	t.Helper()
	sub, err := nc.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return sub
}
