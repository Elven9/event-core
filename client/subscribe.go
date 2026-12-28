package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
)

// Subscribe option defaults and limits.
const (
	defaultSubscribeConcurrency = 1
	maxSubscribeConcurrency     = 256
	defaultMaxRunTime           = time.Hour
	defaultShutdownGrace        = 30 * time.Second
)

// Pull loop timing.
const (
	// subscribeFetchWait bounds one pull request, so a request lost with
	// the connection is replaced soon after a reconnect.
	subscribeFetchWait = 5 * time.Second
	// subscribeFetchHeartbeat lets a pull request notice a dead
	// connection before subscribeFetchWait passes.
	subscribeFetchHeartbeat = time.Second
	// subscribeRetryWait is the pause after a failed pull request.
	subscribeRetryWait = time.Second
)

// jobsStream is the stream every worker-<pool>_<kind> consumer lives
// on.
const jobsStream = "JOBS"

// SubscribeOption changes how Subscribe receives jobs.
type SubscribeOption interface {
	applySubscribe(o *subscribeOptions)
}

// subscribeOptionFunc is a SubscribeOption that runs a function.
type subscribeOptionFunc func(*subscribeOptions)

func (f subscribeOptionFunc) applySubscribe(o *subscribeOptions) { f(o) }

type subscribeOptions struct {
	pool          string
	concurrency   int
	maxRunTime    time.Duration
	shutdownGrace time.Duration
	workerID      string
}

// WithConcurrency sets the most deliveries that may be unfinished at
// once, meaning handed over but without Done, Fail or RequestReview.
// Default 1, valid 1..256.
func WithConcurrency(n int) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.concurrency = n })
}

// WithMaxRunTime sets how long a delivery may run before its context is
// canceled and the attempt counts as failed. Default 1h; it must be
// positive.
func WithMaxRunTime(d time.Duration) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.maxRunTime = d })
}

// WithShutdownGrace sets how long unfinished deliveries may still call
// Done, Fail or RequestReview after Subscribe's ctx is canceled.
// Default 30s; it must not be negative.
func WithShutdownGrace(d time.Duration) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.shutdownGrace = d })
}

// WithWorkerID sets the worker ID reported in lifecycle events. Default
// "<hostname>-<pid>"; it must not be empty.
func WithWorkerID(id string) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.workerID = id })
}

func newSubscribeOptions(opts []SubscribeOption) (subscribeOptions, error) {
	o := subscribeOptions{
		pool:          bus.DefaultPool,
		concurrency:   defaultSubscribeConcurrency,
		maxRunTime:    defaultMaxRunTime,
		shutdownGrace: defaultShutdownGrace,
		workerID:      defaultWorkerID(),
	}
	for _, opt := range opts {
		opt.applySubscribe(&o)
	}
	if err := bus.ValidatePool(o.pool); err != nil {
		return o, fmt.Errorf("%w: %w", ErrInvalidOption, err)
	}
	switch {
	case o.concurrency < 1 || o.concurrency > maxSubscribeConcurrency:
		return o, fmt.Errorf("%w: concurrency %d is not in 1..%d", ErrInvalidOption, o.concurrency, maxSubscribeConcurrency)
	case o.maxRunTime <= 0:
		return o, fmt.Errorf("%w: max run time %s is not positive", ErrInvalidOption, o.maxRunTime)
	case o.shutdownGrace < 0:
		return o, fmt.Errorf("%w: shutdown grace %s is negative", ErrInvalidOption, o.shutdownGrace)
	case o.workerID == "":
		return o, fmt.Errorf("%w: worker ID is empty", ErrInvalidOption)
	}
	return o, nil
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return host + "-" + strconv.Itoa(os.Getpid())
}

// subscription is the state one Subscribe call shares with its
// deliveries.
type subscription struct {
	conn       *Conn
	ctx        context.Context // Subscribe's ctx; canceled = shutdown
	opts       subscribeOptions
	kind       bus.JobKind
	consumer   jetstream.Consumer
	ackWait    time.Duration
	maxDeliver int           // <= 0: unlimited
	slots      chan struct{} // one token per unfinished delivery
}

// Subscribe receives jobs of the kind declared on T in one pool,
// "default" unless WithPool is given, from the existing consumer
// worker-<pool>_<kind>; it never creates or changes consumers. A worker
// serving several pools calls Subscribe once per pool. A missing
// consumer returns ErrNoConsumer and an invalid pool ErrInvalidOption. Each job is handed over as a Delivery, to be finished with
// Done, Fail or RequestReview.
//
// At most Concurrency deliveries are unfinished at once. The channel is
// closed when ctx is canceled and pulling has stopped; unfinished
// deliveries then have ShutdownGrace to finish. Runtime errors, e.g. a
// lost connection, are logged through the Conn's logger and pulling
// resumes after a reconnect.
func Subscribe[T proto.Message](ctx context.Context, c *Conn, opts ...SubscribeOption) (<-chan *Delivery[T], error) {
	var zero T
	kind, err := bus.KindOf(zero)
	if err != nil {
		return nil, fmt.Errorf("client: subscribe: %w", err)
	}
	o, err := newSubscribeOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("client: subscribe %s: %w", kind.Kind, err)
	}
	durable := bus.ConsumerName(o.pool, kind.Kind)
	cons, err := c.js.Consumer(ctx, jobsStream, durable)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, fmt.Errorf("%w: subscribe %s: %s on %s: %w", ErrNoConsumer, kind.Kind, durable, jobsStream, err)
		}
		return nil, fmt.Errorf("client: subscribe %s: bind to %s: %w", kind.Kind, durable, err)
	}
	info := cons.CachedInfo()
	ackWait := info.Config.AckWait
	if ackWait <= 0 {
		ackWait = 30 * time.Second // the server's default
	}

	s := &subscription{
		conn:       c,
		ctx:        ctx,
		opts:       o,
		kind:       kind,
		consumer:   cons,
		ackWait:    ackWait,
		maxDeliver: info.Config.MaxDeliver,
		slots:      make(chan struct{}, o.concurrency),
	}
	ch := make(chan *Delivery[T])
	go subscribeLoop(s, ch)
	return ch, nil
}

// subscribeLoop pulls one message per free slot until Subscribe's ctx
// is canceled or the connection is closed, then closes ch.
func subscribeLoop[T proto.Message](s *subscription, ch chan<- *Delivery[T]) {
	defer close(ch)
	log := s.conn.logger.With("kind", s.kind.Kind, "pool", s.opts.pool, "worker_id", s.opts.workerID)
	failing := false
	for {
		select {
		case s.slots <- struct{}{}:
		case <-s.ctx.Done():
			return
		}
		msg, err := s.fetchOne()
		switch {
		case s.ctx.Err() != nil:
			if msg != nil {
				// Pulled while shutting down: give it back right away.
				s.nakNow(msg, log)
			}
			<-s.slots
			return
		case err != nil:
			<-s.slots
			if s.conn.nc.IsClosed() {
				log.Warn("client: subscribe: connection closed, stopping", "error", err)
				return
			}
			if !failing {
				log.Warn("client: subscribe: pull failed, retrying", "error", err)
				failing = true
			}
			select {
			case <-time.After(subscribeRetryWait):
			case <-s.ctx.Done():
				return
			}
			continue
		case msg == nil:
			<-s.slots
			continue
		}
		if failing {
			log.Info("client: subscribe: pulling again")
			failing = false
		}
		handleSubscribeMsg(s, msg, ch, log)
	}
}

// fetchOne waits for one message. It returns nil, nil when none came in
// time.
func (s *subscription) fetchOne() (jetstream.Msg, error) {
	ctx, cancel := context.WithTimeout(s.ctx, subscribeFetchWait)
	defer cancel()
	batch, err := s.consumer.Fetch(1, jetstream.FetchContext(ctx), jetstream.FetchHeartbeat(subscribeFetchHeartbeat))
	if err != nil {
		return nil, err
	}
	var msg jetstream.Msg
	for m := range batch.Messages() {
		msg = m
	}
	if msg != nil {
		return msg, nil
	}
	if err := batch.Error(); err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		return nil, err
	}
	return nil, nil
}

func (s *subscription) nakNow(msg jetstream.Msg, log *slog.Logger) {
	if err := msg.Nak(); err != nil {
		log.Warn("client: subscribe: nak", "error", err)
	}
}

// handleSubscribeMsg decodes msg, announces the attempt and hands the
// delivery over. It holds a slot on entry and releases it unless the
// delivery was handed over (then Done, Fail or RequestReview releases
// it).
func handleSubscribeMsg[T proto.Message](s *subscription, msg jetstream.Msg, ch chan<- *Delivery[T], log *slog.Logger) {
	var attempt uint32 = 1
	if md, err := msg.Metadata(); err == nil {
		attempt = uint32(min(md.NumDelivered, uint64(^uint32(0))))
	} else {
		log.Warn("client: subscribe: read message metadata", "error", err)
	}

	job, payload, err := decodeSubscribeJob[T](msg, s.kind)
	if err != nil {
		s.rejectUndecodable(msg, job, attempt, err, log)
		<-s.slots
		return
	}

	d := newDelivery(s, msg, job, payload, attempt, log)
	pubCtx, cancel := context.WithTimeout(context.Background(), pushAckTimeout)
	_, err = bus.Publish(pubCtx, s.conn.nc, s.conn.js, s.conn.cfg.Name, &eventcorev1.JobStarted{
		JobId:      d.Job.ID,
		Kind:       d.Job.Kind,
		Pool:       d.Job.Pool,
		Attempt:    attempt,
		WorkerId:   s.opts.workerID,
		Attributes: d.Job.Attributes,
	}, "")
	cancel()
	if err != nil {
		log.Warn("client: subscribe: publish JobStarted", "job_id", d.Job.ID, "attempt", attempt, "error", err)
	}
	d.start()

	select {
	case ch <- d:
		d.markHandedOver()
	case <-s.ctx.Done():
		d.abandon() // naks with no delay
	case <-d.ctx.Done():
		// Expired (e.g. max run time) before anyone took it; the expiry
		// already settled the message.
		d.releaseSlot()
	}
}

// decodeSubscribeJob decodes the Job in msg and its payload as T. On
// failure it still returns what could be decoded of the Job.
func decodeSubscribeJob[T proto.Message](msg jetstream.Msg, kind bus.JobKind) (*eventcorev1.Job, T, error) {
	var zero T
	job := &eventcorev1.Job{}
	if err := proto.Unmarshal(msg.Data(), job); err != nil {
		return nil, zero, fmt.Errorf("decode job: %w", err)
	}
	if job.GetPayloadType() != kind.PayloadType {
		return job, zero, fmt.Errorf("payload type %q, want %q", job.GetPayloadType(), kind.PayloadType)
	}
	payload := zero.ProtoReflect().New().Interface().(T)
	if err := proto.Unmarshal(job.GetPayload(), payload); err != nil {
		return job, zero, fmt.Errorf("decode payload %s: %w", kind.PayloadType, err)
	}
	return job, payload, nil
}

// rejectUndecodable records a message that can never run and removes
// it, so it doesn't come back.
func (s *subscription) rejectUndecodable(msg jetstream.Msg, job *eventcorev1.Job, attempt uint32, cause error, log *slog.Logger) {
	jobID := job.GetId()
	if jobID == "" {
		jobID = msg.Headers().Get("Ec-Id")
	}
	// The Job may not have decoded; the consumer's pool is the same.
	pool := job.GetPool()
	if pool == "" {
		pool = s.opts.pool
	}
	log.Error("client: subscribe: rejecting undecodable job", "job_id", jobID, "error", cause)
	s.publishJobFailed(&eventcorev1.JobFailed{
		JobId:      jobID,
		Kind:       s.kind.Kind,
		Pool:       pool,
		Attempt:    attempt,
		WorkerId:   s.opts.workerID,
		Duration:   durationpb.New(0),
		Reason:     truncateReason(cause.Error()),
		WillRetry:  false,
		Attributes: job.GetAttributes(),
	})
	if err := msg.Term(); err != nil {
		log.Warn("client: subscribe: terminate undecodable job", "job_id", jobID, "error", err)
	}
}

// publishJobFailed hands ev to the Conn's outbox: it is tried once
// right away and, if that fails, retried in the background until
// stored. The outbox logs what becomes of it; the message action that
// follows doesn't depend on it.
func (s *subscription) publishJobFailed(ev *eventcorev1.JobFailed) {
	s.conn.outbox.publish(ev, ev.GetJobId())
}

// attemptsLeft reports whether the message may be delivered again after
// the given attempt.
func (s *subscription) attemptsLeft(attempt uint32) bool {
	return s.maxDeliver <= 0 || int64(attempt) < int64(s.maxDeliver)
}

// subscribeCreatedAt converts a Job's created_at, keeping the zero time when it
// is unset.
func subscribeCreatedAt(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}
