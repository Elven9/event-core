// Package topology defines event-core's JetStream streams and its
// consumers, one per pool and job kind, and applies them to a server
// (D11).
//
// Pools are deployment config: callers pass the output of Pools, which
// always includes bus.DefaultPool.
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
	"slices"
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

// consumerStream is the stream all of Consumers() live on: every pool
// and job kind is a work-queue consumer of JOBS.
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
	// ErrInvalidPool means a pool name is invalid or listed twice.
	ErrInvalidPool = errors.New("topology: invalid pool")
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

// Pools validates the pool names of a deployment with bus.ValidatePool,
// adds bus.DefaultPool and returns them sorted. A name listed twice
// fails, except bus.DefaultPool, which may be listed even though it is
// always added. Errors wrap ErrInvalidPool and name the pool.
func Pools(names []string) ([]string, error) {
	pools := []string{bus.DefaultPool}
	seen := map[string]bool{}
	for _, name := range names {
		if err := bus.ValidatePool(name); err != nil {
			return nil, fmt.Errorf("%w: %q: %w", ErrInvalidPool, name, err)
		}
		if seen[name] {
			return nil, fmt.Errorf("%w: %q is listed twice", ErrInvalidPool, name)
		}
		seen[name] = true
		if name != bus.DefaultPool {
			pools = append(pools, name)
		}
	}
	slices.Sort(pools)
	return pools, nil
}

// Consumers returns one durable pull consumer per pool and registered
// job kind, sorted by pool, then kind. pools is the output of Pools.
// All of them live on the JOBS stream.
func Consumers(pools []string) []jetstream.ConsumerConfig {
	pools = slices.Sorted(slices.Values(pools))
	kinds := slices.SortedFunc(slices.Values(bus.JobKinds()), func(a, b bus.JobKind) int {
		return strings.Compare(a.Kind, b.Kind)
	})
	consumers := make([]jetstream.ConsumerConfig, 0, len(pools)*len(kinds))
	for _, p := range pools {
		for _, k := range kinds {
			consumers = append(consumers, jetstream.ConsumerConfig{
				Durable:       bus.ConsumerName(p, k.Kind),
				FilterSubject: bus.JobSubject(p, k.Kind),
				AckPolicy:     jetstream.AckExplicitPolicy,
				AckWait:       30 * time.Second,
				MaxDeliver:    k.MaxAttempts,
				MaxAckPending: 1000,
				DeliverPolicy: jetstream.DeliverAllPolicy,
			})
		}
	}
	return consumers
}

// Validate checks, without network, that every stored event's route
// points to a defined stream whose subjects cover the route's subject,
// that job kinds are valid and unique, and that pools are valid and
// unique. pools is the output of Pools.
func Validate(pools []string) error {
	if err := validatePools(pools); err != nil {
		return err
	}
	return validate(bus.Routes(), Streams(), bus.JobKinds())
}

// validatePools checks that every pool is a valid, unique pool name.
func validatePools(pools []string) error {
	seen := make(map[string]bool, len(pools))
	for _, p := range pools {
		if err := bus.ValidatePool(p); err != nil {
			return fmt.Errorf("%w: %q: %w", ErrInvalidPool, p, err)
		}
		if seen[p] {
			return fmt.Errorf("%w: %q is listed twice", ErrInvalidPool, p)
		}
		seen[p] = true
	}
	return nil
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
