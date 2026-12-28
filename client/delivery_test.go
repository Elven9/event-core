package client_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

func TestDoneRecordsJobCompletedWithResultsAndAcks(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ch := w.subscribe(t, client.WithWorkerID("worker-a"))
	d := receive(t, ch)
	ref := &eventcorev1.ObjectRef{Bucket: "b", Key: "k"}

	if err := d.Done(ref); err != nil {
		t.Fatalf("Done() error = %v", err)
	}

	var done eventcorev1.JobCompleted
	w.waitEvent(t, "job.completed.echo", &done)
	if done.GetJobId() != id || done.GetAttempt() != 1 || done.GetWorkerId() != "worker-a" || done.GetAttributes()["corr"] != "c-1" {
		t.Fatalf("JobCompleted = %v, want job_id %s, attempt 1, worker_id worker-a, corr=c-1", &done, id)
	}
	if rs := done.GetResults(); len(rs) != 1 || rs[0].GetBucket() != "b" || rs[0].GetKey() != "k" {
		t.Fatalf("JobCompleted results = %v, want [b/k]", rs)
	}
	if done.GetDuration() == nil {
		t.Fatal("JobCompleted duration unset")
	}
	w.waitJobsEmpty(t)
	expectNoDelivery(t, ch, 2*testAckWait)
}

func TestFinishingCancelsDeliveryContext(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	d := receive(t, w.subscribe(t))

	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}

	if d.Context().Err() == nil {
		t.Fatal("delivery context not canceled after Done")
	}
}

func TestFailWithRetryRedeliversAfterDelay(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ch := w.subscribe(t)
	d := receive(t, ch)
	const delay = 300 * time.Millisecond

	start := time.Now()
	if err := d.Fail(client.Retry(errors.New("busy"), delay)); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if !failed.GetWillRetry() || failed.GetReason() != "busy" || failed.GetJobId() != id {
		t.Fatalf("JobFailed = %v, want will_retry true, reason busy, job_id %s", &failed, id)
	}
	again := receive(t, ch)
	if elapsed := time.Since(start); elapsed < delay {
		t.Fatalf("redelivered after %s, want at least %s", elapsed, delay)
	}
	if again.Job.ID != id || again.Job.Attempt != 2 {
		t.Fatalf("redelivered id/attempt = %q/%d, want %q/2", again.Job.ID, again.Job.Attempt, id)
	}
}

func TestFailWithAttemptsLeftRedeliversAfterBackoff(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ch := w.subscribe(t)
	d := receive(t, ch)

	start := time.Now()
	if err := d.Fail(errors.New("boom")); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if !failed.GetWillRetry() || failed.GetAttempt() != 1 {
		t.Fatalf("JobFailed will_retry/attempt = %v/%d, want true/1", failed.GetWillRetry(), failed.GetAttempt())
	}
	again := receive(t, ch)
	// The first backoff step is 1s.
	if elapsed := time.Since(start); elapsed < 900*time.Millisecond {
		t.Fatalf("redelivered after %s, want about 1s", elapsed)
	}
	if again.Job.ID != id || again.Job.Attempt != 2 {
		t.Fatalf("redelivered id/attempt = %q/%d, want %q/2", again.Job.ID, again.Job.Attempt, id)
	}
}

func TestFailWithPermanentTerminatesJob(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	ch := w.subscribe(t)
	d := receive(t, ch)

	if err := d.Fail(client.Permanent(errors.New("bad input"))); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if failed.GetWillRetry() || failed.GetReason() != "bad input" {
		t.Fatalf("JobFailed will_retry/reason = %v/%q, want false/bad input", failed.GetWillRetry(), failed.GetReason())
	}
	w.waitJobsEmpty(t)
	expectNoDelivery(t, ch, 2*testAckWait)
}

func TestFailOnLastAttemptTerminatesJob(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 1) // attempt 1 is the last
	w.push(t)
	ch := w.subscribe(t)
	d := receive(t, ch)

	if err := d.Fail(errors.New("boom")); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if failed.GetWillRetry() {
		t.Fatal("JobFailed will_retry = true, want false on the last attempt")
	}
	w.waitJobsEmpty(t)
	expectNoDelivery(t, ch, 2*testAckWait)
}

func TestFailWhileServerUnreachableStoresJobFailedAfterReconnect(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo", 5)
	id := w.push(t)
	d := receive(t, w.subscribe(t))
	w.cut(t)

	if err := d.Fail(errors.New("boom")); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}
	w.proxy.restore()

	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if failed.GetJobId() != id || failed.GetReason() != "boom" || !failed.GetWillRetry() {
		t.Fatalf("JobFailed = %v, want job_id %s, reason boom, will_retry true", &failed, id)
	}
	if !w.logs.has(slog.LevelWarn, "queued for retry", id) {
		t.Fatalf("logs = %v, want JobFailed queued in the outbox for retry", w.logs.lines())
	}
}

func TestDoneOnLastAttemptWhileServerUnreachableReturnsNilAndStoresJobCompletedAfterReconnect(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo_once", 1)
	id := w.pushOnce(t)
	d := receive(t, w.subscribeOnce(t))
	w.cut(t)

	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v, want nil (queued for retry)", err)
	}
	w.proxy.restore()

	var done eventcorev1.JobCompleted
	w.waitEvent(t, "job.completed.echo_once", &done)
	if done.GetJobId() != id || done.GetAttempt() != 1 {
		t.Fatalf("JobCompleted = %v, want job_id %s, attempt 1", &done, id)
	}
}

func TestRequestReviewOnLastAttemptWhileServerUnreachableReturnsNilAndStoresJobReviewRequestedAfterReconnect(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo_once", 1)
	id := w.pushOnce(t)
	d := receive(t, w.subscribeOnce(t))
	w.cut(t)

	if err := d.RequestReview(); err != nil {
		t.Fatalf("RequestReview() error = %v, want nil (queued for retry)", err)
	}
	w.proxy.restore()

	var review eventcorev1.JobReviewRequested
	w.waitEvent(t, "job.review_requested.echo_once", &review)
	if review.GetJobId() != id || review.GetAttempt() != 1 {
		t.Fatalf("JobReviewRequested = %v, want job_id %s, attempt 1", &review, id)
	}
}

func TestDoneWithAttemptsLeftWhileServerUnreachableReturnsErrNotRecorded(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo", 5)
	w.push(t)
	d := receive(t, w.subscribe(t))
	w.cut(t)

	err := d.Done()

	if !errors.Is(err, client.ErrNotRecorded) {
		t.Fatalf("Done() error = %v, want ErrNotRecorded", err)
	}
}

func TestDoneWhenJobCompletedNotPublishedReturnsErrNotRecordedAndRedelivers(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ch := w.subscribe(t)
	d := receive(t, ch)
	if err := w.js.DeleteStream(ctxTimeout(t), "JOB_EVENTS"); err != nil {
		t.Fatalf("delete JOB_EVENTS: %v", err)
	}

	err := d.Done()

	if !errors.Is(err, client.ErrNotRecorded) {
		t.Fatalf("Done() error = %v, want ErrNotRecorded", err)
	}
	again := receive(t, ch)
	if again.Job.ID != id || again.Job.Attempt != 2 {
		t.Fatalf("redelivered id/attempt = %q/%d, want %q/2", again.Job.ID, again.Job.Attempt, id)
	}
}

func TestDeliveryPastMaxRunTimeRecordsFailureAndExpires(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	d := receive(t, w.subscribe(t, client.WithMaxRunTime(300*time.Millisecond)))

	waitDone(t, d.Context())

	if !errors.Is(d.Context().Err(), context.DeadlineExceeded) {
		t.Fatalf("delivery ctx error = %v, want DeadlineExceeded", d.Context().Err())
	}
	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	if failed.GetReason() != "max run time exceeded" || !failed.GetWillRetry() {
		t.Fatalf("JobFailed reason/will_retry = %q/%v, want max run time exceeded/true", failed.GetReason(), failed.GetWillRetry())
	}
	if err := d.Done(); !errors.Is(err, client.ErrExpired) {
		t.Fatalf("Done() error = %v, want ErrExpired", err)
	}
}

func TestDeliveryWithFailingHeartbeatsExpires(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	// The client stays disconnected for longer than the AckWait after
	// the restart below, so heartbeats fail.
	w := newWorkerEnvOn(t, srv, testAckWait, 5, client.Config{ReconnectWait: 5 * testAckWait})
	w.push(t)
	d := receive(t, w.subscribe(t))

	srv.Restart(t)
	waitDone(t, d.Context())

	if !errors.Is(context.Cause(d.Context()), client.ErrExpired) {
		t.Fatalf("delivery ctx cause = %v, want ErrExpired", context.Cause(d.Context()))
	}
	if err := d.Fail(errors.New("late")); !errors.Is(err, client.ErrExpired) {
		t.Fatalf("Fail() error = %v, want ErrExpired", err)
	}
}

func TestDeliveryWithLostHeartbeatsOnLastAttemptStoresJobFailedWithoutRetry(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo_once", 1)
	id := w.pushOnce(t)
	d := receive(t, w.subscribeOnce(t))

	w.cut(t)
	waitDone(t, d.Context())
	w.proxy.restore()

	if !errors.Is(context.Cause(d.Context()), client.ErrExpired) {
		t.Fatalf("delivery ctx cause = %v, want ErrExpired", context.Cause(d.Context()))
	}
	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo_once", &failed)
	checkHeartbeatsLost(t, &failed, id, false)
}

func TestDeliveryWithLostHeartbeatsWithAttemptsLeftStoresJobFailedWithRetry(t *testing.T) {
	t.Parallel()
	w := newCutWorkerEnv(t, "echo", 5)
	id := w.push(t)
	d := receive(t, w.subscribe(t))

	w.cut(t)
	waitDone(t, d.Context())
	w.proxy.restore()

	if !errors.Is(context.Cause(d.Context()), client.ErrExpired) {
		t.Fatalf("delivery ctx cause = %v, want ErrExpired", context.Cause(d.Context()))
	}
	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.echo", &failed)
	checkHeartbeatsLost(t, &failed, id, true)
}

// checkHeartbeatsLost checks the JobFailed of a delivery of job id whose
// heartbeats failed for longer than testAckWait.
func checkHeartbeatsLost(t *testing.T, failed *eventcorev1.JobFailed, id string, willRetry bool) {
	t.Helper()
	const reason = "lost connection: heartbeats failed for longer than the ack wait"
	if failed.GetJobId() != id || failed.GetAttempt() != 1 || failed.GetReason() != reason || failed.GetWillRetry() != willRetry {
		t.Fatalf("JobFailed = %v, want job_id %s, attempt 1, reason %q, will_retry %v", failed, id, reason, willRetry)
	}
	if got := failed.GetDuration().AsDuration(); got < testAckWait {
		t.Fatalf("JobFailed duration = %s, want at least the %s ack wait", got, testAckWait)
	}
}

func TestDeliveryPastShutdownGraceExpires(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	ctx, cancel := context.WithCancel(t.Context())
	ch, err := client.Subscribe[*eventcoretestv1.EchoJob](ctx, w.conn, client.WithShutdownGrace(200*time.Millisecond))
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	d := receive(t, ch)

	cancel()
	waitDone(t, d.Context())

	if !errors.Is(context.Cause(d.Context()), client.ErrExpired) {
		t.Fatalf("delivery ctx cause = %v, want ErrExpired", context.Cause(d.Context()))
	}
	if err := d.Done(); !errors.Is(err, client.ErrExpired) {
		t.Fatalf("Done() error = %v, want ErrExpired", err)
	}
}

func TestSecondFinishReturnsErrAlreadyFinished(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	d := receive(t, w.subscribe(t))
	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}

	if err := d.Fail(errors.New("again")); !errors.Is(err, client.ErrAlreadyFinished) {
		t.Fatalf("second call error = %v, want ErrAlreadyFinished", err)
	}
}

func TestFailWithNilErrorReturnsErrNilErrorAndLeavesDeliveryUnfinished(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	d := receive(t, w.subscribe(t))

	if err := d.Fail(nil); !errors.Is(err, client.ErrNilError) {
		t.Fatalf("Fail(nil) error = %v, want ErrNilError", err)
	}

	if d.Context().Err() != nil {
		t.Fatalf("delivery ctx error = %v, want still active", d.Context().Err())
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done() after Fail(nil) error = %v, want nil", err)
	}
}

func TestRequestReviewRecordsJobReviewRequestedWithResultsAndAcks(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	id := w.push(t)
	ch := w.subscribe(t, client.WithWorkerID("worker-a"))
	d := receive(t, ch)
	ref := &eventcorev1.ObjectRef{Bucket: "b", Key: "k"}

	if err := d.RequestReview(ref); err != nil {
		t.Fatalf("RequestReview() error = %v", err)
	}

	var review eventcorev1.JobReviewRequested
	w.waitEvent(t, "job.review_requested.echo", &review)
	if review.GetJobId() != id || review.GetKind() != "echo" || review.GetAttempt() != 1 || review.GetWorkerId() != "worker-a" || review.GetAttributes()["corr"] != "c-1" {
		t.Fatalf("JobReviewRequested = %v, want job_id %s, kind echo, attempt 1, worker_id worker-a, corr=c-1", &review, id)
	}
	if rs := review.GetResults(); len(rs) != 1 || rs[0].GetBucket() != "b" || rs[0].GetKey() != "k" {
		t.Fatalf("JobReviewRequested results = %v, want [b/k]", rs)
	}
	if review.GetDuration() == nil {
		t.Fatal("JobReviewRequested duration unset")
	}
	w.waitJobsEmpty(t)
	expectNoDelivery(t, ch, 2*testAckWait)
}

func TestRequestReviewOnFinishedDeliveryReturnsErrAlreadyFinished(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		first, second func(d *echoDelivery) error
	}{
		{"RequestReview after Done", done, requestReview},
		{"RequestReview after Fail", failBoom, requestReview},
		{"Done after RequestReview", requestReview, done},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := newWorkerEnv(t, testAckWait, 5)
			w.push(t)
			d := receive(t, w.subscribe(t))
			if err := tt.first(d); err != nil {
				t.Fatalf("first call error = %v", err)
			}

			if err := tt.second(d); !errors.Is(err, client.ErrAlreadyFinished) {
				t.Fatalf("second call error = %v, want ErrAlreadyFinished", err)
			}
		})
	}
}

func TestRequestReviewAfterMaxRunTimeReturnsErrExpired(t *testing.T) {
	t.Parallel()
	w := newWorkerEnv(t, testAckWait, 5)
	w.push(t)
	d := receive(t, w.subscribe(t, client.WithMaxRunTime(300*time.Millisecond)))

	waitDone(t, d.Context())

	if err := d.RequestReview(); !errors.Is(err, client.ErrExpired) {
		t.Fatalf("RequestReview() error = %v, want ErrExpired", err)
	}
}

func TestCodeImplementationFailWithPlainErrorTerminatesJob(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	conn := connect(t, srv)
	id, err := client.Push(ctxTimeout(t), conn, &eventcorev1.CodeImplementationJob{
		WorkingDirectory: "/work",
		PlanPath:         "/work/plan.md",
	})
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	ch, err := client.Subscribe[*eventcorev1.CodeImplementationJob](t.Context(), conn, client.WithConcurrency(2))
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	var d *client.Delivery[*eventcorev1.CodeImplementationJob]
	select {
	case d = <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("no delivery after %s", testTimeout)
	}

	if err := d.Fail(errors.New("tests fail")); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	_, js := rawConn(t, srv)
	jobs, err := js.Stream(ctxTimeout(t), "JOBS")
	if err != nil {
		t.Fatalf("get JOBS: %v", err)
	}
	events, err := js.Stream(ctxTimeout(t), "JOB_EVENTS")
	if err != nil {
		t.Fatalf("get JOB_EVENTS: %v", err)
	}
	w := &workerEnv{jobs: jobs, events: events}
	var failed eventcorev1.JobFailed
	w.waitEvent(t, "job.failed.code_implementation", &failed)
	if failed.GetJobId() != id || failed.GetWillRetry() || failed.GetReason() != "tests fail" {
		t.Fatalf("JobFailed = %v, want job_id %s, will_retry false, reason tests fail", &failed, id)
	}
	w.waitJobsEmpty(t)
	select {
	case again := <-ch:
		t.Fatalf("got delivery of job %s attempt %d, want none", again.Job.ID, again.Job.Attempt)
	case <-time.After(2 * testAckWait):
	}
}

func done(d *echoDelivery) error          { return d.Done() }
func requestReview(d *echoDelivery) error { return d.RequestReview() }
func failBoom(d *echoDelivery) error      { return d.Fail(errors.New("boom")) }

func TestRetryAndPermanentKeepTheCause(t *testing.T) {
	t.Parallel()
	cause := fmt.Errorf("wrapped: %w", context.Canceled)
	tests := []struct {
		name string
		err  error
	}{
		{"Retry", client.Retry(cause, time.Second)},
		{"Permanent", client.Permanent(cause)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if !errors.Is(tt.err, context.Canceled) {
				t.Fatalf("errors.Is(%v, context.Canceled) = false, want true", tt.err)
			}
			if tt.err.Error() != cause.Error() {
				t.Fatalf("Error() = %q, want %q", tt.err.Error(), cause.Error())
			}
		})
	}
}
