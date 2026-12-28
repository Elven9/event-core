package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
)

// maxReasonBytes is the longest JobFailed.reason.
const maxReasonBytes = 1024

// deliveryBackoff is the redelivery delay after a plain Fail, indexed
// by attempt - 1; later attempts use the last value.
var deliveryBackoff = []time.Duration{
	time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
}

// Causes of a canceled delivery context, see context.Cause. The expiry
// causes wrap ErrExpired.
var (
	errDeliveryMaxRunTime = fmt.Errorf("%w: max run time exceeded", ErrExpired)
	errDeliveryHeartbeat  = fmt.Errorf("%w: heartbeats failed for longer than the ack wait", ErrExpired)
	errDeliveryShutdown   = fmt.Errorf("%w: shutdown grace passed", ErrExpired)
	errDeliveryFinished   = errors.New("client: delivery finished")
)

// JobFailed reasons the client sets itself.
const (
	// maxRunTimeReason is the reason when MaxRunTime passes.
	maxRunTimeReason = "max run time exceeded"
	// heartbeatLostReason is the reason when heartbeats failed for
	// longer than the consumer's ack wait.
	heartbeatLostReason = "lost connection: heartbeats failed for longer than the ack wait"
)

// Job is a job as handed to a worker.
type Job[T proto.Message] struct {
	ID, Kind, Pool string
	Attempt        uint32 // 1-based
	CreatedAt      time.Time
	Attributes     map[string]string
	Payload        T
}

type deliveryState int

const (
	deliveryActive   deliveryState = iota
	deliveryFinished               // Done, Fail or RequestReview took it
	deliveryExpired                // its context was canceled first
)

// Delivery is one attempt of a job. Finish it with exactly one call to
// Done, Fail or RequestReview; its methods are safe for concurrent use.
type Delivery[T proto.Message] struct {
	Job Job[T]

	sub *subscription
	msg jetstream.Msg
	log *slog.Logger

	ctx         context.Context
	cancel      context.CancelCauseFunc
	stopTimeout context.CancelFunc
	stop        chan struct{} // closed when the delivery leaves deliveryActive

	mu           sync.Mutex
	state        deliveryState
	handedOverAt time.Time

	slotOnce sync.Once
}

func newDelivery[T proto.Message](s *subscription, msg jetstream.Msg, job *eventcorev1.Job, payload T, attempt uint32, log *slog.Logger) *Delivery[T] {
	base, cancel := context.WithCancelCause(context.Background())
	// Not derived from Subscribe's ctx, so shutdown can grant a grace
	// period.
	ctx, stopTimeout := context.WithTimeoutCause(base, s.opts.maxRunTime, errDeliveryMaxRunTime)
	return &Delivery[T]{
		Job: Job[T]{
			ID:         job.GetId(),
			Kind:       s.kind.Kind,
			Pool:       job.GetPool(),
			Attempt:    attempt,
			CreatedAt:  subscribeCreatedAt(job.GetCreatedAt()),
			Attributes: job.GetAttributes(),
			Payload:    payload,
		},
		sub:         s,
		msg:         msg,
		log:         log.With("job_id", job.GetId(), "attempt", attempt),
		ctx:         ctx,
		cancel:      cancel,
		stopTimeout: stopTimeout,
		stop:        make(chan struct{}),
	}
}

// Context returns the delivery's context. It is canceled when Done,
// Fail or RequestReview is called, when MaxRunTime passes, when
// heartbeats fail for longer than the consumer's ack wait, or when the
// shutdown grace passes; context.Cause tells which.
func (d *Delivery[T]) Context() context.Context { return d.ctx }

// Done records the job as completed with the given results and acks it.
// Nil means JobCompleted was stored, or queued for retry.
//
// With attempts left, JobCompleted gets one try; if it fails, the job
// is given back for another attempt and Done returns ErrNotRecorded.
// On the job's last attempt JobCompleted goes through the outbox: if
// the first try fails, it is queued and retried in the background, the
// message is acked once (best effort) and Done returns nil. Only if the
// outbox drops it (queue full or connection closing) is the message
// given back and ErrNotRecorded returned.
//
// It returns ErrExpired when the context was already canceled and
// ErrAlreadyFinished when the delivery was already finished.
func (d *Delivery[T]) Done(results ...*eventcorev1.ObjectRef) error {
	return d.succeed("done", func(duration *durationpb.Duration) proto.Message {
		return &eventcorev1.JobCompleted{
			JobId:      d.Job.ID,
			Kind:       d.Job.Kind,
			Pool:       d.Job.Pool,
			Attempt:    d.Job.Attempt,
			WorkerId:   d.sub.opts.workerID,
			Duration:   duration,
			Results:    results,
			Attributes: d.Job.Attributes,
		}
	})
}

// RequestReview records that the job's results need a review and acks
// it; the job is finished. Any kind may call it. Nil means
// JobReviewRequested was stored, or queued for retry.
//
// With attempts left, JobReviewRequested gets one try; if it fails, the
// job is given back for another attempt and RequestReview returns
// ErrNotRecorded. On the job's last attempt it goes through the outbox,
// as with Done: a failed first try is queued for retry, the message is
// acked once (best effort) and RequestReview returns nil. Only if the
// outbox drops it (queue full or connection closing) is the message
// given back and ErrNotRecorded returned.
//
// It returns ErrExpired when the context was already canceled and
// ErrAlreadyFinished when the delivery was already finished.
func (d *Delivery[T]) RequestReview(results ...*eventcorev1.ObjectRef) error {
	return d.succeed("request review", func(duration *durationpb.Duration) proto.Message {
		return &eventcorev1.JobReviewRequested{
			JobId:      d.Job.ID,
			Kind:       d.Job.Kind,
			Pool:       d.Job.Pool,
			Attempt:    d.Job.Attempt,
			WorkerId:   d.sub.opts.workerID,
			Duration:   duration,
			Results:    results,
			Attributes: d.Job.Attributes,
		}
	})
}

// succeed finishes the delivery by publishing the event built by event
// and double-acking the message, the path Done and RequestReview share.
// With attempts left, if the event can't be published, it naks without
// delay and returns ErrNotRecorded; on the last attempt the event goes
// through the outbox (see succeedLast). op names the call in errors and
// logs.
func (d *Delivery[T]) succeed(op string, event func(duration *durationpb.Duration) proto.Message) error {
	if err := d.begin(); err != nil {
		return err
	}
	defer d.finish()

	msg := event(durationpb.New(d.runDuration()))
	if !d.sub.attemptsLeft(d.Job.Attempt) {
		return d.succeedLast(op, msg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), pushAckTimeout)
	defer cancel()
	if _, err := bus.Publish(ctx, d.sub.conn.nc, d.sub.conn.js, d.sub.conn.cfg.Name, msg, ""); err != nil {
		if nakErr := d.msg.Nak(); nakErr != nil {
			d.log.Warn("client: "+op+": nak after failed "+string(msg.ProtoReflect().Descriptor().Name()), "error", nakErr)
		}
		return fmt.Errorf("%w: job %s: %w", ErrNotRecorded, d.Job.ID, err)
	}
	if err := d.msg.DoubleAck(ctx); err != nil {
		return fmt.Errorf("client: %s job %s: ack: %w", op, d.Job.ID, err)
	}
	return nil
}

// succeedLast is succeed on the job's last attempt. The server won't
// deliver the job again, so giving it back can't help: msg goes through
// the outbox instead. Stored, the message is double-acked as usual.
// Queued for retry, the double ack is tried once, a failure is only
// logged, and the result is nil. Dropped by the outbox, the message is
// given back (best effort) and ErrNotRecorded returned.
func (d *Delivery[T]) succeedLast(op string, msg proto.Message) error {
	name := string(msg.ProtoReflect().Descriptor().Name())
	res := d.sub.conn.outbox.publish(msg, d.Job.ID)
	if res == outboxDropped {
		if err := d.msg.Nak(); err != nil {
			d.log.Warn("client: "+op+": nak after dropped "+name, "error", err)
		}
		return fmt.Errorf("%w: job %s: %s dropped by the outbox", ErrNotRecorded, d.Job.ID, name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), pushAckTimeout)
	defer cancel()
	err := d.msg.DoubleAck(ctx)
	switch {
	case err == nil:
		return nil
	case res == outboxQueued:
		// MaxDeliver is reached: the server won't deliver it again.
		d.log.Warn("client: "+op+": ack after queued "+name, "error", err)
		return nil
	default:
		return fmt.Errorf("client: %s job %s: ack: %w", op, d.Job.ID, err)
	}
}

// Fail records the attempt as failed. The job is retried after a
// backoff (1s, 5s, 30s, 2m, then 10m by attempt) or after the delay
// given with Retry, unless err is marked with Permanent or no attempts
// are left; then it is terminated. Fail(nil) returns ErrNilError and
// leaves the delivery unfinished. It returns ErrExpired when the
// context was already canceled and ErrAlreadyFinished when the delivery
// was already finished.
func (d *Delivery[T]) Fail(err error) error {
	if err == nil {
		// Checked after the state, so a finished delivery still reports
		// that first.
		if stateErr := d.check(); stateErr != nil {
			return stateErr
		}
		return ErrNilError
	}
	if beginErr := d.begin(); beginErr != nil {
		return beginErr
	}
	defer d.finish()

	var perm *permanentError
	willRetry := !errors.As(err, &perm) && d.sub.attemptsLeft(d.Job.Attempt)
	delay := deliveryBackoffFor(d.Job.Attempt)
	var retry *retryError
	if errors.As(err, &retry) {
		delay = retry.after
	}
	if actErr := d.recordFailure(err.Error(), willRetry, delay); actErr != nil {
		return fmt.Errorf("client: fail job %s: %w", d.Job.ID, actErr)
	}
	return nil
}

// recordFailure hands JobFailed to the outbox and naks with delay or
// terminates the message.
func (d *Delivery[T]) recordFailure(reason string, willRetry bool, delay time.Duration) error {
	d.sub.publishJobFailed(&eventcorev1.JobFailed{
		JobId:      d.Job.ID,
		Kind:       d.Job.Kind,
		Pool:       d.Job.Pool,
		Attempt:    d.Job.Attempt,
		WorkerId:   d.sub.opts.workerID,
		Duration:   durationpb.New(d.runDuration()),
		Reason:     truncateReason(reason),
		WillRetry:  willRetry,
		Attributes: d.Job.Attributes,
	})
	if willRetry {
		return d.msg.NakWithDelay(delay)
	}
	return d.msg.Term()
}

// check returns the error for a finishing call (Done, Fail or
// RequestReview) in the current state,
// or nil when the delivery is still active.
func (d *Delivery[T]) check() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.checkLocked()
}

func (d *Delivery[T]) checkLocked() error {
	switch d.state {
	case deliveryFinished:
		return ErrAlreadyFinished
	case deliveryExpired:
		// A call after expiry still frees the delivery's slot: the
		// worker is done with it.
		d.releaseSlot()
		return context.Cause(d.ctx)
	}
	if d.ctx.Err() != nil {
		// MaxRunTime passed but the supervisor hasn't settled the
		// delivery yet. It still records the failure; the call is too
		// late all the same.
		d.releaseSlot()
		return context.Cause(d.ctx)
	}
	return nil
}

// begin moves an active delivery to deliveryFinished, stopping its
// heartbeat, or returns why it can't.
func (d *Delivery[T]) begin() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.checkLocked(); err != nil {
		return err
	}
	d.state = deliveryFinished
	close(d.stop)
	return nil
}

// finish cancels the context and frees the slot after Done, Fail or
// RequestReview.
func (d *Delivery[T]) finish() {
	d.cancel(errDeliveryFinished)
	d.stopTimeout()
	d.releaseSlot()
}

// settle moves an active delivery to state and reports whether it did.
func (d *Delivery[T]) settle(state deliveryState) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state != deliveryActive {
		return false
	}
	d.state = state
	close(d.stop)
	return true
}

func (d *Delivery[T]) releaseSlot() {
	d.slotOnce.Do(func() { <-d.sub.slots })
}

func (d *Delivery[T]) markHandedOver() {
	d.mu.Lock()
	d.handedOverAt = time.Now()
	d.mu.Unlock()
}

// runDuration is the time since the job was handed over, or 0 if it
// wasn't.
func (d *Delivery[T]) runDuration() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handedOverAt.IsZero() {
		return 0
	}
	return time.Since(d.handedOverAt)
}

// abandon gives back a delivery nobody received because Subscribe's
// ctx was canceled.
func (d *Delivery[T]) abandon() {
	if d.settle(deliveryFinished) {
		if err := d.msg.Nak(); err != nil {
			d.log.Warn("client: subscribe: nak on shutdown", "error", err)
		}
		d.cancel(errDeliveryFinished)
		d.stopTimeout()
	}
	d.releaseSlot()
}

// start runs the delivery's supervisor: heartbeats, MaxRunTime and the
// shutdown grace.
func (d *Delivery[T]) start() {
	go d.supervise()
}

func (d *Delivery[T]) supervise() {
	ackWait := d.sub.ackWait
	heartbeat := time.NewTicker(max(ackWait/3, time.Millisecond))
	defer heartbeat.Stop()
	lastBeat := time.Now()
	shutdown := d.sub.ctx.Done()
	var grace <-chan time.Time
	for {
		select {
		case <-d.stop:
			return
		case <-d.ctx.Done():
			// Only the MaxRunTime timeout cancels an active delivery
			// without settling it first.
			d.expireMaxRunTime()
			return
		case <-heartbeat.C:
			if d.beat() {
				lastBeat = time.Now()
			} else if time.Since(lastBeat) > ackWait {
				d.expireHeartbeat()
				return
			}
		case <-shutdown:
			shutdown = nil
			timer := time.NewTimer(d.sub.opts.shutdownGrace)
			defer timer.Stop()
			grace = timer.C
		case <-grace:
			d.expireShutdown()
			return
		}
	}
}

// beat sends one in-progress ack and reports whether it likely reached
// the server. A publish while disconnected is only buffered, so it
// counts as failed.
func (d *Delivery[T]) beat() bool {
	if !d.sub.conn.nc.IsConnected() {
		return false
	}
	return d.msg.InProgress() == nil
}

func (d *Delivery[T]) expireMaxRunTime() {
	if !d.settle(deliveryExpired) {
		return
	}
	d.log.Warn("client: delivery exceeded max run time", "max_run_time", d.sub.opts.maxRunTime)
	willRetry := d.sub.attemptsLeft(d.Job.Attempt)
	if err := d.recordFailure(maxRunTimeReason, willRetry, deliveryBackoffFor(d.Job.Attempt)); err != nil {
		d.log.Warn("client: settle message after max run time", "error", err)
	}
	d.cancel(errDeliveryMaxRunTime)
}

// expireHeartbeat expires a delivery whose heartbeats failed for longer
// than the ack wait and hands JobFailed to the outbox. There is no
// message action: the server may already have redelivered the message
// elsewhere.
func (d *Delivery[T]) expireHeartbeat() {
	if !d.settle(deliveryExpired) {
		return
	}
	d.log.Warn("client: delivery heartbeats failed for longer than the ack wait", "ack_wait", d.sub.ackWait)
	duration := d.runDuration()
	// Canceled first: the outbox's first try can block for up to its
	// ack timeout, and the worker should see ErrExpired right away.
	d.cancel(errDeliveryHeartbeat)
	d.stopTimeout()
	d.sub.publishJobFailed(&eventcorev1.JobFailed{
		JobId:      d.Job.ID,
		Kind:       d.Job.Kind,
		Pool:       d.Job.Pool,
		Attempt:    d.Job.Attempt,
		WorkerId:   d.sub.opts.workerID,
		Duration:   durationpb.New(duration),
		Reason:     truncateReason(heartbeatLostReason),
		WillRetry:  d.sub.attemptsLeft(d.Job.Attempt),
		Attributes: d.Job.Attributes,
	})
}

func (d *Delivery[T]) expireShutdown() {
	if !d.settle(deliveryExpired) {
		return
	}
	d.log.Warn("client: delivery unfinished after shutdown grace", "shutdown_grace", d.sub.opts.shutdownGrace)
	if err := d.msg.Nak(); err != nil {
		d.log.Warn("client: nak after shutdown grace", "error", err)
	}
	d.cancel(errDeliveryShutdown)
	d.stopTimeout()
}

// deliveryBackoffFor returns the redelivery delay after a failed
// attempt (1-based).
func deliveryBackoffFor(attempt uint32) time.Duration {
	i := min(int(max(attempt, 1))-1, len(deliveryBackoff)-1)
	return deliveryBackoff[i]
}

// truncateReason makes s a valid JobFailed reason: valid UTF-8 and at
// most maxReasonBytes, cut at a rune boundary.
func truncateReason(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= maxReasonBytes {
		return s
	}
	cut := maxReasonBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// Retry marks err so that Fail retries the job after the given delay
// instead of the default backoff, if attempts are left. The result
// unwraps to err and has its message. Retry(nil, d) returns nil.
func Retry(err error, after time.Duration) error {
	if err == nil {
		return nil
	}
	return &retryError{err: err, after: after}
}

// Permanent marks err so that Fail never retries the job. The result
// unwraps to err and has its message. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

type retryError struct {
	err   error
	after time.Duration
}

func (e *retryError) Error() string { return e.err.Error() }
func (e *retryError) Unwrap() error { return e.err }

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }
