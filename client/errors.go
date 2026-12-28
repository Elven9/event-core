package client

import (
	"errors"

	"github.com/Elven9/event-core/internal/bus"
)

// Errors returned by the client. Compare with errors.Is; they are usually
// wrapped with more context.
var (
	// ErrNotAJob means the payload type has no (eventcore.v1.job) option.
	// Use a payload type from eventcorev1. It is the same value as the
	// internal bus error, so errors.Is matches either way.
	ErrNotAJob = bus.ErrNotAJob
	// ErrNoConsumer means the consumer worker-<pool>_<kind> doesn't
	// exist; check the pool name or run cmd/provision with the pool.
	// Push and Subscribe return it.
	ErrNoConsumer = errors.New("client: consumer does not exist")
	// ErrNoStream means no stream stores the job's subject. Run
	// cmd/provision.
	ErrNoStream = errors.New("client: no stream for subject")
	// ErrPublishTimeout means JetStream didn't ack in time. Push again with
	// the same job ID; deduplication prevents duplicates.
	ErrPublishTimeout = errors.New("client: no JetStream ack in time")
	// ErrNotRecorded means JobCompleted or JobReviewRequested couldn't be
	// published and the job was given back, so it runs again. Done and
	// RequestReview return it only when attempts are left: on the last
	// attempt the event is queued in the outbox for retry instead, unless
	// the outbox drops it (queue full or connection closing).
	ErrNotRecorded = errors.New("client: job completion not recorded")
	// ErrExpired means the delivery's context was already canceled.
	ErrExpired = errors.New("client: delivery expired")
	// ErrAlreadyFinished means Done, Fail or RequestReview was called on a
	// delivery that one of them already finished.
	ErrAlreadyFinished = errors.New("client: delivery already finished")
	// ErrNilError means Fail was called with a nil error.
	ErrNilError = errors.New("client: Fail called with nil error")
	// ErrInvalidOption means a Config field or an option is invalid, e.g.
	// an empty Name, WebSocketHeaders with a URL that isn't ws:// or
	// wss://, a PingInterval outside 1s..10m, or a pool given with
	// WithPool that doesn't match ^[a-z0-9][a-z0-9-]{0,31}$.
	ErrInvalidOption = errors.New("client: invalid option")
)
