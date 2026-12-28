// Package topology defines event-core's JetStream streams and per-kind
// consumers and applies them to a server (D11).
//
// Apply creates what is missing and updates what differs, so it is safe
// to run any number of times. It never deletes streams or consumers;
// Unknown lists the ones it doesn't define so callers can warn about
// them.
package topology

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/Elven9/event-core/internal/bus"
)

// Stream names.
const (
	jobsStream      = "JOBS"
	jobEventsStream = "JOB_EVENTS"
)

// consumerStream is the stream all of Consumers() live on: every job
// kind is a work-queue consumer of JOBS.
const consumerStream = jobsStream

const (
	retention   = 7 * 24 * time.Hour
	dedupWindow = 2 * time.Minute
	mib         = 1 << 20
)

var (
	// ErrUncoveredRoute means an event's stream isn't defined, or its
	// subject isn't covered by that stream's subjects.
	ErrUncoveredRoute = errors.New("topology: route not covered by its stream")
	// ErrInvalidKind means a job kind is invalid or duplicated.
	ErrInvalidKind = errors.New("topology: invalid job kind")
	// ErrImmutableField means a change NATS can't apply in place; it is
	// migrated by hand.
	ErrImmutableField = errors.New("topology: field can't be updated in place")
)

var kindPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// Change is what Apply did, or would do in a dry run, to one object.
type Change struct {
	Kind   string   // "stream" | "consumer"
	Name   string   // stream name or consumer durable name
	Action string   // "create" | "update" | "unchanged"
	Diff   []string // changed fields, for update
}

// Streams returns the configuration of every stream event-core uses.
func Streams() []jetstream.StreamConfig {
	return []jetstream.StreamConfig{
		{
			Name:       jobsStream,
			Subjects:   []string{"job.run.>"},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			Replicas:   1,
			MaxAge:     retention,
			MaxBytes:   512 * mib,
			Discard:    jetstream.DiscardNew,
			Duplicates: dedupWindow,
		},
		{
			Name:       jobEventsStream,
			Subjects:   []string{"job.started.>", "job.completed.>", "job.failed.>", "job.review_requested.>"},
			Retention:  jetstream.LimitsPolicy,
			Storage:    jetstream.FileStorage,
			Replicas:   1,
			MaxAge:     retention,
			MaxBytes:   384 * mib,
			Discard:    jetstream.DiscardOld,
			Duplicates: dedupWindow,
		},
	}
}

// Consumers returns one durable pull consumer per registered job kind.
// All of them live on the JOBS stream.
func Consumers() []jetstream.ConsumerConfig {
	kinds := bus.JobKinds()
	consumers := make([]jetstream.ConsumerConfig, 0, len(kinds))
	for _, k := range kinds {
		consumers = append(consumers, jetstream.ConsumerConfig{
			Durable:       bus.ConsumerName(bus.DefaultPool, k.Kind),
			FilterSubject: bus.JobSubject(bus.DefaultPool, k.Kind),
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       30 * time.Second,
			MaxDeliver:    k.MaxAttempts,
			MaxAckPending: 1000,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		})
	}
	return consumers
}

// Validate checks, without network, that every stored event's route
// points to a defined stream whose subjects cover the route's subject,
// and that job kinds are valid and unique.
func Validate() error {
	return validate(bus.Routes(), Streams(), bus.JobKinds())
}

func validate(routes []bus.Route, streams []jetstream.StreamConfig, kinds []bus.JobKind) error {
	byName := make(map[string]jetstream.StreamConfig, len(streams))
	for _, s := range streams {
		byName[s.Name] = s
	}
	for _, r := range routes {
		if r.Stream == "" {
			continue // not stored
		}
		s, ok := byName[r.Stream]
		if !ok {
			return fmt.Errorf("%w: route %s: stream %s is not defined", ErrUncoveredRoute, r.Type, r.Stream)
		}
		subject := wildcardSubject(r.Subject)
		if !coveredByAny(subject, s.Subjects) {
			return fmt.Errorf("%w: route %s: subject %s is not covered by stream %s subjects %v",
				ErrUncoveredRoute, r.Type, subject, s.Name, s.Subjects)
		}
	}
	seen := make(map[string]string, len(kinds))
	for _, k := range kinds {
		if !kindPattern.MatchString(k.Kind) {
			return fmt.Errorf("%w: kind %q of %s does not match %s", ErrInvalidKind, k.Kind, k.PayloadType, kindPattern)
		}
		if other, dup := seen[k.Kind]; dup {
			return fmt.Errorf("%w: kind %q is declared by both %s and %s", ErrInvalidKind, k.Kind, other, k.PayloadType)
		}
		seen[k.Kind] = k.PayloadType
	}
	return nil
}

// wildcardSubject replaces each {placeholder} token of a subject
// template with "*".
func wildcardSubject(template string) string {
	tokens := strings.Split(template, ".")
	for i, t := range tokens {
		if strings.HasPrefix(t, "{") && strings.HasSuffix(t, "}") {
			tokens[i] = "*"
		}
	}
	return strings.Join(tokens, ".")
}

func coveredByAny(subject string, filters []string) bool {
	for _, f := range filters {
		if covers(f, subject) {
			return true
		}
	}
	return false
}

// covers reports whether every subject matched by subject (which may
// contain wildcards) is also matched by filter, using NATS rules: "*"
// matches one token and a trailing ">" matches one or more tokens.
func covers(filter, subject string) bool {
	ft := strings.Split(filter, ".")
	st := strings.Split(subject, ".")
	for i, f := range ft {
		if f == ">" {
			return i == len(ft)-1 && len(st) > i
		}
		if i >= len(st) {
			return false
		}
		switch s := st[i]; {
		case s == ">":
			return false // filter is narrower than a full wildcard
		case f == "*":
			// covers any single token, "*" included
		case f != s:
			return false
		}
	}
	return len(ft) == len(st)
}
