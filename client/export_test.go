package client

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"
)

// Exported for the external client_test package, so outbox tests can
// make publishing fail and shrink the outbox's limits.

// OutboxResult is what became of an event handed to the outbox.
type OutboxResult = outboxResult

// Outbox results.
const (
	OutboxStored  = outboxStored
	OutboxQueued  = outboxQueued
	OutboxDropped = outboxDropped
)

// OutboxPublisher publishes one try of an outbox entry with event ID id.
type OutboxPublisher = func(ctx context.Context, ev proto.Message, id string) error

// OutboxLimits are the outbox's limits; zero fields keep the current
// value.
type OutboxLimits struct {
	MaxQueue   int
	MaxAge     time.Duration
	CloseWait  time.Duration
	MinBackoff time.Duration
	MaxBackoff time.Duration
	AckTimeout time.Duration
}

// WrapOutboxPublisher replaces c's outbox publisher with wrap(current).
func WrapOutboxPublisher(c *Conn, wrap func(next OutboxPublisher) OutboxPublisher) {
	o := c.outbox
	o.mu.Lock()
	defer o.mu.Unlock()
	o.settings.publish = wrap(o.settings.publish)
}

// SetOutboxLimits changes c's outbox limits.
func SetOutboxLimits(c *Conn, l OutboxLimits) {
	o := c.outbox
	o.mu.Lock()
	defer o.mu.Unlock()
	s := &o.settings
	set := func(dst *time.Duration, v time.Duration) {
		if v != 0 {
			*dst = v
		}
	}
	if l.MaxQueue != 0 {
		s.maxQueue = l.MaxQueue
	}
	set(&s.maxAge, l.MaxAge)
	set(&s.closeWait, l.CloseWait)
	set(&s.minBackoff, l.MinBackoff)
	set(&s.maxBackoff, l.MaxBackoff)
	set(&s.ackTimeout, l.AckTimeout)
}

// OutboxPublish hands ev to c's outbox.
func OutboxPublish(c *Conn, ev proto.Message, jobID string) OutboxResult {
	return c.outbox.publish(ev, jobID)
}

// ConsumerChecks returns how many consumer checks Push sent on c.
func ConsumerChecks(c *Conn) int {
	c.consumersMu.Lock()
	defer c.consumersMu.Unlock()
	return c.consumerChecks
}

// IsConnected reports whether c's NATS connection is up.
func IsConnected(c *Conn) bool {
	return c.nc.IsConnected()
}
