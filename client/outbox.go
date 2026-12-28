package client

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// Outbox defaults; tests shrink them through outboxSettings.
const (
	outboxMaxQueue   = 1024
	outboxMaxAge     = 24 * time.Hour
	outboxCloseWait  = 30 * time.Second
	outboxMinBackoff = time.Second
	outboxMaxBackoff = 30 * time.Second
)

// outboxResult says what became of an event handed to outbox.publish.
type outboxResult int

const (
	// outboxStored means the first try stored the event.
	outboxStored outboxResult = iota
	// outboxQueued means the first try failed and the event waits in
	// the queue for a retry.
	outboxQueued
	// outboxDropped means the event was not stored and won't be retried:
	// the queue was full or the outbox closed.
	outboxDropped
)

// outboxPublisher publishes one try of an outbox entry with event ID id
// (Ec-Id and Nats-Msg-Id) and waits, bounded by ctx, for the ack.
type outboxPublisher func(ctx context.Context, ev proto.Message, id string) error

// outboxSettings are the outbox's publisher and limits. They are
// separate so tests can change them on a running outbox.
type outboxSettings struct {
	publish    outboxPublisher
	maxQueue   int           // most queued entries
	maxAge     time.Duration // entries older than this are dropped
	closeWait  time.Duration // how long close waits for the queue
	minBackoff time.Duration // first wait after a failed retry
	maxBackoff time.Duration // longest wait between retries
	ackTimeout time.Duration // longest wait for the ack of one try
}

// outboxEntry is one event that must not be lost.
type outboxEntry struct {
	ev      proto.Message
	id      string // event ID, the same for every try
	jobID   string // for logs
	created time.Time
}

// outbox carries job outcome events that must not be lost: when the
// first try to publish one fails, a single goroutine retries it, in
// order, with backoff, until it is stored, too old, or the outbox is
// closed. Duplicates from retries whose earlier ack was lost are
// dropped by JetStream's dedup window. Entries live in memory only.
type outbox struct {
	logger      *slog.Logger
	connected   func() bool     // whether the connection is up now
	reconnected chan struct{}   // signaled by the reconnect handler
	wake        chan struct{}   // signaled when an entry is queued
	connClosed  <-chan struct{} // closed when the connection is closed for good
	ctx         context.Context // canceled to stop the worker and its try
	cancel      context.CancelFunc
	done        chan struct{} // closed when the worker returns
	closeOnce   sync.Once

	mu       sync.Mutex
	settings outboxSettings
	queue    []outboxEntry
	inflight int           // first tries running in callers' goroutines
	closed   bool          // no new entries accepted
	stopped  bool          // the worker is gone; nothing more is queued
	changed  chan struct{} // closed and replaced on every state change
}

// newOutbox returns an outbox publishing with publish and starts its
// worker. connected reports whether the connection is up; connClosed is
// closed when the connection is closed for good.
func newOutbox(publish outboxPublisher, connected func() bool, connClosed <-chan struct{}, logger *slog.Logger) *outbox {
	ctx, cancel := context.WithCancel(context.Background())
	o := &outbox{
		logger:      logger,
		connected:   connected,
		reconnected: make(chan struct{}, 1),
		wake:        make(chan struct{}, 1),
		connClosed:  connClosed,
		ctx:         ctx,
		cancel:      cancel,
		done:        make(chan struct{}),
		changed:     make(chan struct{}),
		settings: outboxSettings{
			publish:    publish,
			maxQueue:   outboxMaxQueue,
			maxAge:     outboxMaxAge,
			closeWait:  outboxCloseWait,
			minBackoff: outboxMinBackoff,
			maxBackoff: outboxMaxBackoff,
			ackTimeout: pushAckTimeout,
		},
	}
	go o.run()
	return o
}

// publish tries to publish ev once right away, in the caller's
// goroutine. If that fails, ev is queued for retries. jobID is the
// event's job ID, for logs. The result says whether ev was stored,
// queued, or dropped.
func (o *outbox) publish(ev proto.Message, jobID string) outboxResult {
	attrs := []any{"job_id", jobID, "event_type", eventType(ev)}
	u, err := uuid.NewV7()
	if err != nil {
		o.logger.Error("client: outbox: dropped event: new event id", append(attrs, "error", err)...)
		return outboxDropped
	}
	e := outboxEntry{ev: ev, id: u.String(), jobID: jobID, created: time.Now()}

	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		o.logger.Error("client: outbox: dropped event: outbox closed", attrs...)
		return outboxDropped
	}
	o.inflight++
	s := o.settings
	o.mu.Unlock()

	err = o.try(context.Background(), s, e)

	o.mu.Lock()
	defer o.mu.Unlock()
	o.inflight--
	defer o.broadcast()
	if err == nil {
		return outboxStored
	}
	switch {
	case o.stopped:
		o.logger.Error("client: outbox: dropped event: outbox closed", append(attrs, "error", err)...)
		return outboxDropped
	case len(o.queue) >= s.maxQueue:
		o.logger.Error("client: outbox: dropped event: queue full", append(attrs, "max_queue", s.maxQueue, "error", err)...)
		return outboxDropped
	}
	o.queue = append(o.queue, e)
	o.logger.Warn("client: outbox: publish failed; queued for retry", append(attrs, "event_id", e.id, "error", err)...)
	select {
	case o.wake <- struct{}{}:
	default:
	}
	return outboxQueued
}

// reconnect tells the worker that the connection is up again. It is
// called from the connection's reconnect handler and doesn't block.
func (o *outbox) reconnect() {
	select {
	case o.reconnected <- struct{}{}:
	default:
	}
}

// close stops taking new entries, waits up to closeWait for the queue
// to empty, then stops the worker and logs every entry still queued at
// Error. Calls after the first return once the first has finished.
func (o *outbox) close() {
	o.closeOnce.Do(func() {
		o.mu.Lock()
		o.closed = true
		wait := o.settings.closeWait
		o.mu.Unlock()

		timer := time.NewTimer(wait)
		defer timer.Stop()
	waiting:
		for {
			o.mu.Lock()
			idle := o.inflight == 0 && len(o.queue) == 0
			changed := o.changed
			o.mu.Unlock()
			if idle {
				break
			}
			select {
			case <-changed:
			case <-timer.C:
				break waiting
			case <-o.connClosed:
				break waiting
			}
		}

		o.cancel()
		<-o.done
		o.mu.Lock()
		o.stopped = true
		left := o.queue
		o.queue = nil
		o.mu.Unlock()
		for _, e := range left {
			o.logger.Error("client: outbox: event not stored before close",
				"job_id", e.jobID, "event_type", eventType(e.ev), "event_id", e.id)
		}
	})
}

// run is the worker: it retries the queue's entries in order until the
// outbox is stopped.
func (o *outbox) run() {
	defer close(o.done)
	failures := 0 // failed retries in a row
	for {
		o.mu.Lock()
		s := o.settings
		var (
			e  outboxEntry
			ok = len(o.queue) > 0
		)
		if ok {
			e = o.queue[0]
		}
		o.mu.Unlock()

		switch {
		case !ok:
			if !o.sleep(o.wake, nil) {
				return
			}
		case time.Since(e.created) > s.maxAge:
			o.logger.Error("client: outbox: dropped event: too old",
				"job_id", e.jobID, "event_type", eventType(e.ev), "event_id", e.id, "max_age", s.maxAge)
			o.pop()
		case !o.connected():
			if !o.sleep(o.reconnected, nil) {
				return
			}
		default:
			if err := o.try(o.ctx, s, e); err != nil {
				if o.ctx.Err() != nil {
					return
				}
				timer := time.NewTimer(backoffAfter(failures, s))
				alive := o.sleep(o.reconnected, timer.C)
				timer.Stop()
				if !alive {
					return
				}
				failures++
				continue
			}
			o.logger.Info("client: outbox: queued event stored",
				"job_id", e.jobID, "event_type", eventType(e.ev), "event_id", e.id)
			o.pop()
			failures = 0
		}
	}
}

// backoffAfter returns the wait after failures+1 failed retries in a
// row: minBackoff, doubling, at most maxBackoff.
func backoffAfter(failures int, s outboxSettings) time.Duration {
	d := s.minBackoff
	for range failures {
		if d >= s.maxBackoff {
			break
		}
		d *= 2
	}
	return min(d, s.maxBackoff)
}

// sleep waits for a signal on a or b (nil channels never fire). It
// returns false when the outbox was stopped instead.
func (o *outbox) sleep(a <-chan struct{}, b <-chan time.Time) bool {
	select {
	case <-a:
	case <-b:
	case <-o.ctx.Done():
		return false
	}
	return true
}

// try publishes e once, waiting at most s.ackTimeout for the ack.
func (o *outbox) try(ctx context.Context, s outboxSettings, e outboxEntry) error {
	ctx, cancel := context.WithTimeout(ctx, s.ackTimeout)
	defer cancel()
	return s.publish(ctx, e.ev, e.id)
}

// pop removes the queue's first entry.
func (o *outbox) pop() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.queue[0] = outboxEntry{}
	o.queue = o.queue[1:]
	o.broadcast()
}

// broadcast wakes everyone waiting on o.changed. o.mu must be held.
func (o *outbox) broadcast() {
	close(o.changed)
	o.changed = make(chan struct{})
}

// eventType returns the full proto name of ev, e.g.
// "eventcore.v1.JobFailed".
func eventType(ev proto.Message) string {
	return string(ev.ProtoReflect().Descriptor().FullName())
}
