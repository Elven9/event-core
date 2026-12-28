package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/internal/bus"
)

// pushAckTimeout is the longest Push waits for the JetStream ack.
const pushAckTimeout = 5 * time.Second

// PushOption changes how Push publishes a job.
type PushOption interface {
	applyPush(o *pushOptions)
}

// pushOptionFunc is a PushOption that runs a function.
type pushOptionFunc func(*pushOptions)

func (f pushOptionFunc) applyPush(o *pushOptions) { f(o) }

type pushOptions struct {
	jobID      string
	attributes map[string]string
	pool       string
}

// PoolOption is accepted by both Push and Subscribe.
type PoolOption interface {
	PushOption
	SubscribeOption
}

// poolOption is the PoolOption returned by WithPool.
type poolOption string

func (p poolOption) applyPush(o *pushOptions)           { o.pool = string(p) }
func (p poolOption) applySubscribe(o *subscribeOptions) { o.pool = string(p) }

// WithPool sets the pool the job is pushed to. Default "default". The
// pool must match ^[a-z0-9][a-z0-9-]{0,31}$ and be provisioned. On
// Subscribe it picks the pool served: the worker receives only jobs
// pushed to that pool.
func WithPool(pool string) PoolOption {
	return poolOption(pool)
}

// WithJobID sets the job ID instead of a new UUIDv7. Pushing the same ID
// again within the dedup window (2 min) is accepted, but the job isn't
// queued twice, so a push can be retried safely.
func WithJobID(id string) PushOption {
	return pushOptionFunc(func(o *pushOptions) { o.jobID = id })
}

// WithAttributes sets the job's attributes, e.g. correlation IDs. They
// are copied to the job's lifecycle events and aren't used for routing.
func WithAttributes(a map[string]string) PushOption {
	return pushOptionFunc(func(o *pushOptions) { o.attributes = a })
}

// Push publishes a Job carrying payload to a pool, "default" unless
// WithPool is given, and returns its ID. The kind comes from the
// payload's (eventcore.v1.job) option.
//
// Before publishing, Push checks that the consumer
// worker-<pool>_<kind> exists and returns ErrNoConsumer if it doesn't;
// a consumer found once isn't checked again for the Conn's lifetime.
// An invalid pool returns ErrInvalidOption without contacting the
// server. Push waits at most 5 s in all, or until the ctx deadline if
// sooner, for the check and the JetStream ack.
func Push(ctx context.Context, c *Conn, payload proto.Message, opts ...PushOption) (jobID string, err error) {
	o := pushOptions{pool: bus.DefaultPool}
	for _, opt := range opts {
		opt.applyPush(&o)
	}
	if err := bus.ValidatePool(o.pool); err != nil {
		return "", fmt.Errorf("%w: push: %w", ErrInvalidOption, err)
	}
	kind, err := bus.KindOf(payload)
	if err != nil {
		return "", fmt.Errorf("client: push: %w", err)
	}
	body, err := proto.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("client: push: encode %s: %w", kind.PayloadType, err)
	}
	jobID = o.jobID
	if jobID == "" {
		u, err := uuid.NewV7()
		if err != nil {
			return "", fmt.Errorf("client: push: new job id: %w", err)
		}
		jobID = u.String()
	}
	job := &eventcorev1.Job{
		Id:          jobID,
		Kind:        kind.Kind,
		PayloadType: kind.PayloadType,
		Payload:     body,
		CreatedAt:   timestamppb.Now(),
		Attributes:  o.attributes,
		Pool:        o.pool,
	}

	ctx, cancel := context.WithTimeout(ctx, pushAckTimeout)
	defer cancel()
	if err := c.checkConsumer(ctx, o.pool, kind.Kind); err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
			return "", fmt.Errorf("%w: push job %s: %w", ErrNoConsumer, jobID, err)
		}
		return "", fmt.Errorf("client: push job %s: %w", jobID, err)
	}
	if _, err := bus.Publish(ctx, c.nc, c.js, c.cfg.Name, job, jobID); err != nil {
		switch {
		case errors.Is(err, jetstream.ErrNoStreamResponse):
			return "", fmt.Errorf("%w: push job %s: %w", ErrNoStream, jobID, err)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
			return "", fmt.Errorf("%w: push job %s: %w", ErrPublishTimeout, jobID, err)
		default:
			return "", fmt.Errorf("client: push job %s: %w", jobID, err)
		}
	}
	return jobID, nil
}

// checkConsumer returns nil when the consumer worker-<pool>_<kind>
// exists on JOBS. A consumer found is remembered for the Conn's
// lifetime; a failed check isn't, so the next Push checks again. A
// missing consumer or stream returns an error wrapping
// jetstream.ErrConsumerNotFound or jetstream.ErrStreamNotFound.
//
// Concurrent first pushes of one pool and kind may each check; that
// is harmless and keeps the lock off the network call.
func (c *Conn) checkConsumer(ctx context.Context, pool, kind string) error {
	key := pool + "/" + kind
	c.consumersMu.Lock()
	_, found := c.consumers[key]
	if !found {
		c.consumerChecks++
	}
	c.consumersMu.Unlock()
	if found {
		return nil
	}

	name := bus.ConsumerName(pool, kind)
	if _, err := c.js.Consumer(ctx, jobsStream, name); err != nil {
		return fmt.Errorf("check consumer %s on %s: %w", name, jobsStream, err)
	}

	c.consumersMu.Lock()
	defer c.consumersMu.Unlock()
	if c.consumers == nil {
		c.consumers = make(map[string]struct{})
	}
	c.consumers[key] = struct{}{}
	return nil
}
