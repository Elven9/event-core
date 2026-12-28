package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
)

// Watch limits and defaults.
const (
	watchStream        = "JOB_EVENTS"
	defaultWatchBuffer = 64
	maxWatchBuffer     = 4096
	// watchRetryWait is the pause before Watch recreates its consumer
	// after an error the ordered consumer couldn't recover from itself.
	watchRetryWait = time.Second
	// watchCleanupTimeout bounds deleting the consumer when Watch stops.
	watchCleanupTimeout = 2 * time.Second
)

// JobEventType is the type of a job lifecycle event.
type JobEventType int

// Job lifecycle event types.
const (
	JobStartedEvent JobEventType = iota + 1
	JobCompletedEvent
	JobFailedEvent
	JobReviewRequestedEvent
)

// String returns the type's subject token: started, completed, failed
// or review_requested.
func (t JobEventType) String() string {
	switch t {
	case JobStartedEvent:
		return "started"
	case JobCompletedEvent:
		return "completed"
	case JobFailedEvent:
		return "failed"
	case JobReviewRequestedEvent:
		return "review_requested"
	default:
		return fmt.Sprintf("JobEventType(%d)", int(t))
	}
}

// JobEvent is a job lifecycle event read from the JOB_EVENTS stream.
type JobEvent struct {
	Seq    uint64 // JOB_EVENTS stream sequence; resume with FromSeq(Seq+1)
	ID     string // event ID (Ec-Id)
	Time   time.Time
	Source string
	Type   JobEventType
	// Exactly one is set, matching Type.
	Started         *eventcorev1.JobStarted
	Completed       *eventcorev1.JobCompleted
	Failed          *eventcorev1.JobFailed
	ReviewRequested *eventcorev1.JobReviewRequested
}

// WatchOption changes what Watch streams and from where.
type WatchOption func(*watchOptions)

type watchOptions struct {
	kinds     []string
	types     []JobEventType // nil = all four
	policy    jetstream.DeliverPolicy
	startSeq  uint64
	startTime time.Time
	buffer    int
	err       error // first invalid option
}

func (o *watchOptions) fail(err error) {
	if o.err == nil {
		o.err = err
	}
}

// WatchKind limits Watch to jobs of the kind declared on T. It can be
// given more than once; by default Watch streams all kinds. A T without
// the (eventcore.v1.job) option makes Watch return ErrNotAJob.
func WatchKind[T proto.Message]() WatchOption {
	return func(o *watchOptions) {
		var zero T
		kind, err := bus.KindOf(zero)
		if err != nil {
			o.fail(fmt.Errorf("client: watch: %w", err))
			return
		}
		if !slices.Contains(o.kinds, kind.Kind) {
			o.kinds = append(o.kinds, kind.Kind)
		}
	}
}

// WatchTypes limits Watch to the given event types; by default it
// streams all four. An unknown type, or none, makes Watch return
// ErrInvalidOption.
func WatchTypes(types ...JobEventType) WatchOption {
	return func(o *watchOptions) {
		if len(types) == 0 {
			o.fail(fmt.Errorf("%w: WatchTypes without types", ErrInvalidOption))
			return
		}
		o.types = o.types[:0]
		for _, t := range types {
			if t < JobStartedEvent || t > JobReviewRequestedEvent {
				o.fail(fmt.Errorf("%w: unknown job event type %d", ErrInvalidOption, int(t)))
				return
			}
			if !slices.Contains(o.types, t) {
				o.types = append(o.types, t)
			}
		}
	}
}

// FromNow streams only events stored after Watch starts. It is the
// default.
func FromNow() WatchOption {
	return func(o *watchOptions) { o.policy = jetstream.DeliverNewPolicy }
}

// FromSeq replays stored events from stream sequence seq on, then
// continues live. A sequence older than what the stream still keeps
// starts at the oldest stored event; 0 means the same.
func FromSeq(seq uint64) WatchOption {
	return func(o *watchOptions) {
		o.policy = jetstream.DeliverByStartSequencePolicy
		o.startSeq = max(seq, 1)
	}
}

// FromTime replays stored events from time t on, then continues live.
func FromTime(t time.Time) WatchOption {
	return func(o *watchOptions) {
		o.policy = jetstream.DeliverByStartTimePolicy
		o.startTime = t
	}
}

// WithBuffer sets the capacity of Watch's channel: 1 to 4096, default
// 64. While the channel is full, Watch stops fetching.
func WithBuffer(n int) WatchOption {
	return func(o *watchOptions) {
		if n < 1 || n > maxWatchBuffer {
			o.fail(fmt.Errorf("%w: buffer %d not in 1..%d", ErrInvalidOption, n, maxWatchBuffer))
			return
		}
		o.buffer = n
	}
}

// filterSubjects returns every combination of the chosen types and
// kinds, e.g. job.completed.send_email; with no kinds, job.<type>.*.
func (o *watchOptions) filterSubjects() []string {
	types := o.types
	if len(types) == 0 {
		types = []JobEventType{JobStartedEvent, JobCompletedEvent, JobFailedEvent, JobReviewRequestedEvent}
	}
	kinds := o.kinds
	if len(kinds) == 0 {
		kinds = []string{"*"}
	}
	subjects := make([]string, 0, len(types)*len(kinds))
	for _, t := range types {
		for _, k := range kinds {
			subjects = append(subjects, "job."+t.String()+"."+k)
		}
	}
	return subjects
}

// consumerConfig returns the ordered consumer's config. After an event
// was delivered (lastSeq > 0), it resumes right after it, so recreating
// the consumer causes no gaps or repeats.
func (o *watchOptions) consumerConfig(lastSeq uint64) jetstream.OrderedConsumerConfig {
	cfg := jetstream.OrderedConsumerConfig{
		FilterSubjects: o.filterSubjects(),
		DeliverPolicy:  o.policy,
		ReplayPolicy:   jetstream.ReplayInstantPolicy,
	}
	switch {
	case lastSeq > 0:
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = lastSeq + 1
	case o.policy == jetstream.DeliverByStartSequencePolicy:
		cfg.OptStartSeq = o.startSeq
	case o.policy == jetstream.DeliverByStartTimePolicy:
		t := o.startTime
		cfg.OptStartTime = &t
	}
	return cfg
}

// Watch streams job lifecycle events from JOB_EVENTS in stream order,
// through a short-lived ordered consumer it creates itself (D20). Every
// Watch call gets every matching event. The channel is closed when ctx
// is canceled and the consumer has stopped. Connection loss pauses the
// stream, which resumes after reconnect without gaps or repeats; such
// runtime errors are logged through Config.Logger, not returned.
func Watch(ctx context.Context, c *Conn, opts ...WatchOption) (<-chan JobEvent, error) {
	o := watchOptions{policy: jetstream.DeliverNewPolicy, buffer: defaultWatchBuffer}
	for _, opt := range opts {
		opt(&o)
	}
	if o.err != nil {
		return nil, o.err
	}

	w := &watcher{conn: c, opts: o, out: make(chan JobEvent, o.buffer)}
	cons, iter, err := w.start(ctx)
	if err != nil {
		return nil, err
	}
	go w.run(ctx, cons, iter)
	return w.out, nil
}

// watcher is the state of one Watch call.
type watcher struct {
	conn    *Conn
	opts    watchOptions
	out     chan JobEvent
	lastSeq uint64 // stream sequence of the last event handled
}

// start creates the ordered consumer and its message iterator, resuming
// after lastSeq.
func (w *watcher) start(ctx context.Context) (jetstream.Consumer, jetstream.MessagesContext, error) {
	cons, err := w.conn.js.OrderedConsumer(ctx, watchStream, w.opts.consumerConfig(w.lastSeq))
	if err != nil {
		return nil, nil, fmt.Errorf("client: watch: create consumer on %s: %w", watchStream, err)
	}
	// The iterator prefetches at most one channel's worth, so a full
	// channel stops fetching instead of buffering without bound.
	iter, err := cons.Messages(jetstream.PullMaxMessages(w.opts.buffer))
	if err != nil {
		return nil, nil, fmt.Errorf("client: watch: start fetching from %s: %w", watchStream, err)
	}
	return cons, iter, nil
}

// run forwards events until ctx is canceled or the connection is closed
// for good, then stops the consumer and closes the channel.
func (w *watcher) run(ctx context.Context, cons jetstream.Consumer, iter jetstream.MessagesContext) {
	defer close(w.out)
	for {
		err := w.forward(ctx, iter)
		iter.Stop()
		w.deleteConsumer(cons)
		if ctx.Err() != nil {
			return
		}
		if w.conn.nc.IsClosed() {
			w.conn.logger.Warn("client: watch stopped: connection closed", "name", w.conn.cfg.Name)
			return
		}
		w.conn.logger.Error("client: watch: fetch failed; recreating consumer",
			"name", w.conn.cfg.Name, "last_seq", w.lastSeq, "error", err)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(watchRetryWait):
			}
			cons, iter, err = w.start(ctx)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return
			}
			w.conn.logger.Error("client: watch: recreate consumer failed", "name", w.conn.cfg.Name, "error", err)
		}
	}
}

// forward reads messages from iter and sends their events on the
// channel, blocking while it is full. It returns when ctx is canceled
// or the iterator fails.
func (w *watcher) forward(ctx context.Context, iter jetstream.MessagesContext) error {
	for {
		msg, err := iter.Next(jetstream.NextContext(ctx))
		if err != nil {
			return err
		}
		md, err := msg.Metadata()
		if err != nil {
			// The ordered consumer has already checked the metadata, so
			// this can't happen; skip rather than stop watching.
			w.conn.logger.Error("client: watch: read message metadata", "name", w.conn.cfg.Name,
				"subject", msg.Subject(), "error", err)
			continue
		}
		w.lastSeq = md.Sequence.Stream
		ev, err := decodeWatchEvent(msg, md.Sequence.Stream)
		if err != nil {
			w.conn.logger.Error("client: watch: skipping event that can't be decoded",
				"name", w.conn.cfg.Name, "seq", md.Sequence.Stream, "subject", msg.Subject(), "error", err)
			continue
		}
		select {
		case w.out <- ev:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// deleteConsumer removes the current ordered consumer at once instead of
// leaving it to the server's inactivity cleanup. It is best effort.
func (w *watcher) deleteConsumer(cons jetstream.Consumer) {
	info := cons.CachedInfo()
	if info == nil || w.conn.nc.IsClosed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), watchCleanupTimeout)
	defer cancel()
	if err := w.conn.js.DeleteConsumer(ctx, watchStream, info.Name); err != nil &&
		!errors.Is(err, jetstream.ErrConsumerNotFound) {
		w.conn.logger.Debug("client: watch: delete consumer", "name", w.conn.cfg.Name,
			"consumer", info.Name, "error", err)
	}
}

var (
	jobStartedType         = string((*eventcorev1.JobStarted)(nil).ProtoReflect().Descriptor().FullName())
	jobCompletedType       = string((*eventcorev1.JobCompleted)(nil).ProtoReflect().Descriptor().FullName())
	jobFailedType          = string((*eventcorev1.JobFailed)(nil).ProtoReflect().Descriptor().FullName())
	jobReviewRequestedType = string((*eventcorev1.JobReviewRequested)(nil).ProtoReflect().Descriptor().FullName())
)

// decodeWatchEvent turns a JOB_EVENTS message into a JobEvent. The type
// comes from the Ec-Type header.
func decodeWatchEvent(msg jetstream.Msg, seq uint64) (JobEvent, error) {
	meta, err := bus.ReadMeta(&nats.Msg{Subject: msg.Subject(), Header: msg.Headers()})
	if err != nil {
		return JobEvent{}, err
	}
	ev := JobEvent{Seq: seq, ID: meta.ID, Time: meta.Time, Source: meta.Source}
	var body proto.Message
	switch meta.Type {
	case jobStartedType:
		ev.Type, ev.Started = JobStartedEvent, &eventcorev1.JobStarted{}
		body = ev.Started
	case jobCompletedType:
		ev.Type, ev.Completed = JobCompletedEvent, &eventcorev1.JobCompleted{}
		body = ev.Completed
	case jobFailedType:
		ev.Type, ev.Failed = JobFailedEvent, &eventcorev1.JobFailed{}
		body = ev.Failed
	case jobReviewRequestedType:
		ev.Type, ev.ReviewRequested = JobReviewRequestedEvent, &eventcorev1.JobReviewRequested{}
		body = ev.ReviewRequested
	default:
		return JobEvent{}, fmt.Errorf("unexpected event type %q", meta.Type)
	}
	if err := proto.Unmarshal(msg.Data(), body); err != nil {
		return JobEvent{}, fmt.Errorf("decode %s: %w", meta.Type, err)
	}
	return ev, nil
}
