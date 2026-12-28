package client_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

func TestPushWithSameJobIDQueuesOnce(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	stream := createJobsStream(t, srv)
	createEchoConsumer(t, srv)
	conn := connect(t, srv)

	for range 2 {
		id, err := client.Push(ctxTimeout(t), conn, echo("hi"), client.WithJobID("job-1"))
		if err != nil {
			t.Fatalf("Push() error = %v", err)
		}
		if id != "job-1" {
			t.Fatalf("Push() id = %q, want job-1", id)
		}
	}

	if n := streamMsgs(t, stream); n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
}

func TestPushStoresJobWithPayloadAndSource(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	stream := createJobsStream(t, srv)
	createEchoConsumer(t, srv)
	conn := connect(t, srv)
	attrs := map[string]string{"correlation": "c-1"}
	before := time.Now()

	id, err := client.Push(ctxTimeout(t), conn, echo("hi"), client.WithAttributes(attrs))
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	msg, err := stream.GetLastMsgForSubject(ctxTimeout(t), "job.run.default.echo")
	if err != nil {
		t.Fatalf("get stored job: %v", err)
	}
	var job eventcorev1.Job
	if err := proto.Unmarshal(msg.Data, &job); err != nil {
		t.Fatalf("decode Job: %v", err)
	}
	if len(id) != 36 || id[14] != '7' {
		t.Fatalf("Push() id = %q, want a UUIDv7", id)
	}
	if job.GetId() != id || job.GetKind() != "echo" || job.GetPayloadType() != "eventcoretest.v1.EchoJob" {
		t.Fatalf("Job id/kind/payload_type = %q/%q/%q, want %q/echo/eventcoretest.v1.EchoJob",
			job.GetId(), job.GetKind(), job.GetPayloadType(), id)
	}
	var payload eventcoretestv1.EchoJob
	if err := proto.Unmarshal(job.GetPayload(), &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload.GetText() != "hi" {
		t.Fatalf("payload text = %q, want hi", payload.GetText())
	}
	if got := job.GetAttributes(); len(got) != 1 || got["correlation"] != "c-1" {
		t.Fatalf("attributes = %v, want %v", got, attrs)
	}
	if created := job.GetCreatedAt().AsTime(); created.Before(before.Add(-time.Second)) || created.After(time.Now()) {
		t.Fatalf("created_at = %s, want about %s", created, before)
	}
	if got := msg.Header.Get("Ec-Source"); got != "test-client" {
		t.Fatalf("Ec-Source = %q, want test-client", got)
	}
	if got := msg.Header.Get("Ec-Id"); got != id {
		t.Fatalf("Ec-Id = %q, want the job ID %q", got, id)
	}
}

func TestPushNonJobReturnsErrNotAJob(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	conn := connect(t, srv)

	_, err := client.Push(ctxTimeout(t), conn, &eventcorev1.JobStarted{})
	if !errors.Is(err, client.ErrNotAJob) {
		t.Fatalf("Push() error = %v, want ErrNotAJob", err)
	}
}

func TestPushWithoutJobsStreamReturnsErrNoConsumer(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	conn := connect(t, srv)

	_, err := client.Push(ctxTimeout(t), conn, echo("hi"))
	if !errors.Is(err, client.ErrNoConsumer) {
		t.Fatalf("Push() error = %v, want ErrNoConsumer", err)
	}
}

func TestPushWithoutStreamForSubjectReturnsErrNoStream(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	createJobsStreamElsewhere(t, srv)
	conn := connect(t, srv)

	_, err := client.Push(ctxTimeout(t), conn, echo("hi"))
	if !errors.Is(err, client.ErrNoStream) {
		t.Fatalf("Push() error = %v, want ErrNoStream", err)
	}
}

func TestPushWithoutAckReturnsErrPublishTimeout(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	createJobsStreamElsewhere(t, srv)
	nc, _ := rawConn(t, srv)
	// A plain subscriber takes the publish but never acks it, so the
	// client waits for an ack until the ctx deadline.
	if _, err := nc.SubscribeSync("job.run.default.echo"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	conn := connect(t, srv)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	_, err := client.Push(ctx, conn, echo("hi"))
	if !errors.Is(err, client.ErrPublishTimeout) {
		t.Fatalf("Push() error = %v, want ErrPublishTimeout", err)
	}
}

func echo(text string) *eventcoretestv1.EchoJob {
	return &eventcoretestv1.EchoJob{Text: text}
}
