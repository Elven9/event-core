package topology

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

// Change actions and kinds.
const (
	kindStream   = "stream"
	kindConsumer = "consumer"

	actionCreate    = "create"
	actionUpdate    = "update"
	actionUnchanged = "unchanged"
)

// Apply runs Validate, then creates or updates every stream and then
// every consumer of pools, the output of Pools. Only the fields defined
// here are compared, so values the server fills in don't count as
// changes. Changes NATS can't apply in place fail with ErrImmutableField
// before anything is written. With dryRun it only computes the changes.
// Consumers of pools not listed, and of older layouts, are left as they
// are.
func Apply(ctx context.Context, js jetstream.JetStream, pools []string, dryRun bool) ([]Change, error) {
	if err := Validate(pools); err != nil {
		return nil, err
	}

	// Plan everything first, so an immutable change anywhere stops the
	// run before the server is touched.
	type streamStep struct {
		change Change
		cfg    jetstream.StreamConfig
	}
	var streamSteps []streamStep
	jobsExists := false
	for _, want := range Streams() {
		cur, err := streamConfig(ctx, js, want.Name)
		if err != nil {
			return nil, err
		}
		if cur == nil {
			streamSteps = append(streamSteps, streamStep{Change{Kind: kindStream, Name: want.Name, Action: actionCreate}, want})
			continue
		}
		if want.Name == consumerStream {
			jobsExists = true
		}
		diff, err := diffStream(want, *cur)
		if err != nil {
			return nil, err
		}
		if len(diff) == 0 {
			streamSteps = append(streamSteps, streamStep{change: Change{Kind: kindStream, Name: want.Name, Action: actionUnchanged}})
			continue
		}
		streamSteps = append(streamSteps, streamStep{Change{Kind: kindStream, Name: want.Name, Action: actionUpdate, Diff: diff}, overlayStream(*cur, want)})
	}

	existing := map[string]jetstream.ConsumerConfig{}
	if jobsExists {
		var err error
		if existing, err = consumerConfigs(ctx, js, consumerStream); err != nil {
			return nil, err
		}
	}
	type consumerStep struct {
		change Change
		cfg    jetstream.ConsumerConfig
	}
	var consumerSteps []consumerStep
	for _, want := range Consumers(pools) {
		cur, ok := existing[want.Durable]
		if !ok {
			consumerSteps = append(consumerSteps, consumerStep{Change{Kind: kindConsumer, Name: want.Durable, Action: actionCreate}, want})
			continue
		}
		diff, err := diffConsumer(want, cur)
		if err != nil {
			return nil, err
		}
		if len(diff) == 0 {
			consumerSteps = append(consumerSteps, consumerStep{change: Change{Kind: kindConsumer, Name: want.Durable, Action: actionUnchanged}})
			continue
		}
		consumerSteps = append(consumerSteps, consumerStep{Change{Kind: kindConsumer, Name: want.Durable, Action: actionUpdate, Diff: diff}, overlayConsumer(cur, want)})
	}

	changes := make([]Change, 0, len(streamSteps)+len(consumerSteps))
	for _, s := range streamSteps {
		if !dryRun {
			if err := applyStream(ctx, js, s.change.Action, s.cfg); err != nil {
				return changes, err
			}
		}
		changes = append(changes, s.change)
	}
	for _, c := range consumerSteps {
		if !dryRun {
			if err := applyConsumer(ctx, js, c.change.Action, c.cfg); err != nil {
				return changes, err
			}
		}
		changes = append(changes, c.change)
	}
	return changes, nil
}

// Unknown lists the streams on the server, and the consumers on JOBS,
// that aren't defined here for pools, the output of Pools: e.g.
// consumers of pools no longer listed, or of the old per-kind layout.
// Apply leaves them as they are; callers warn about them.
func Unknown(ctx context.Context, js jetstream.JetStream, pools []string) (streams, consumers []string, err error) {
	defined := map[string]bool{}
	for _, s := range Streams() {
		defined[s.Name] = true
	}
	names := js.StreamNames(ctx)
	for name := range names.Name() {
		if !defined[name] {
			streams = append(streams, name)
		}
	}
	if err := names.Err(); err != nil {
		return nil, nil, fmt.Errorf("topology: list streams: %w", err)
	}

	stream, err := js.Stream(ctx, consumerStream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		slices.Sort(streams)
		return streams, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("topology: stream %s: %w", consumerStream, err)
	}
	definedConsumers := map[string]bool{}
	for _, c := range Consumers(pools) {
		definedConsumers[c.Durable] = true
	}
	cnames := stream.ConsumerNames(ctx)
	for name := range cnames.Name() {
		if !definedConsumers[name] {
			consumers = append(consumers, name)
		}
	}
	if err := cnames.Err(); err != nil {
		return nil, nil, fmt.Errorf("topology: list consumers of %s: %w", consumerStream, err)
	}
	slices.Sort(streams)
	slices.Sort(consumers)
	return streams, consumers, nil
}

// streamConfig returns the config of stream name, or nil when it
// doesn't exist.
func streamConfig(ctx context.Context, js jetstream.JetStream, name string) (*jetstream.StreamConfig, error) {
	s, err := js.Stream(ctx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("topology: get stream %s: %w", name, err)
	}
	cfg := s.CachedInfo().Config
	return &cfg, nil
}

// consumerConfigs returns the configs of all consumers on stream, keyed
// by name.
func consumerConfigs(ctx context.Context, js jetstream.JetStream, stream string) (map[string]jetstream.ConsumerConfig, error) {
	s, err := js.Stream(ctx, stream)
	if err != nil {
		return nil, fmt.Errorf("topology: get stream %s: %w", stream, err)
	}
	configs := map[string]jetstream.ConsumerConfig{}
	list := s.ListConsumers(ctx)
	for info := range list.Info() {
		configs[info.Name] = info.Config
	}
	if err := list.Err(); err != nil {
		return nil, fmt.Errorf("topology: list consumers of %s: %w", stream, err)
	}
	return configs, nil
}

// diffStream lists the defined fields in which cur differs from want,
// or fails with ErrImmutableField when one of them can't be updated.
func diffStream(want, cur jetstream.StreamConfig) ([]string, error) {
	if want.Retention != cur.Retention {
		return nil, immutable(kindStream, want.Name, "Retention", cur.Retention, want.Retention)
	}
	if want.Storage != cur.Storage {
		return nil, immutable(kindStream, want.Name, "Storage", cur.Storage, want.Storage)
	}
	var diff []string
	add := func(field string, changed bool) {
		if changed {
			diff = append(diff, field)
		}
	}
	add("Subjects", !sameSet(want.Subjects, cur.Subjects))
	add("Replicas", want.Replicas != cur.Replicas)
	add("MaxAge", want.MaxAge != cur.MaxAge)
	add("MaxBytes", want.MaxBytes != cur.MaxBytes)
	add("Discard", want.Discard != cur.Discard)
	add("Duplicates", want.Duplicates != cur.Duplicates)
	return diff, nil
}

// diffConsumer lists the defined fields in which cur differs from want,
// or fails with ErrImmutableField when one of them can't be updated.
func diffConsumer(want, cur jetstream.ConsumerConfig) ([]string, error) {
	if want.DeliverPolicy != cur.DeliverPolicy {
		return nil, immutable(kindConsumer, want.Durable, "DeliverPolicy", cur.DeliverPolicy, want.DeliverPolicy)
	}
	if want.AckPolicy != cur.AckPolicy {
		return nil, immutable(kindConsumer, want.Durable, "AckPolicy", cur.AckPolicy, want.AckPolicy)
	}
	var diff []string
	add := func(field string, changed bool) {
		if changed {
			diff = append(diff, field)
		}
	}
	add("FilterSubject", want.FilterSubject != cur.FilterSubject || len(cur.FilterSubjects) > 0)
	add("AckWait", want.AckWait != cur.AckWait)
	add("MaxDeliver", want.MaxDeliver != cur.MaxDeliver)
	add("MaxAckPending", want.MaxAckPending != cur.MaxAckPending)
	return diff, nil
}

func immutable(kind, name, field string, cur, want any) error {
	return fmt.Errorf("%w: %s %s: %s is %v on the server, want %v", ErrImmutableField, kind, name, field, cur, want)
}

// overlayStream sets the fields defined in want on the server's config,
// keeping what the server filled in.
func overlayStream(cur, want jetstream.StreamConfig) jetstream.StreamConfig {
	cur.Subjects = want.Subjects
	cur.Replicas = want.Replicas
	cur.MaxAge = want.MaxAge
	cur.MaxBytes = want.MaxBytes
	cur.Discard = want.Discard
	cur.Duplicates = want.Duplicates
	return cur
}

// overlayConsumer sets the fields defined in want on the server's
// config, keeping what the server filled in.
func overlayConsumer(cur, want jetstream.ConsumerConfig) jetstream.ConsumerConfig {
	cur.FilterSubject = want.FilterSubject
	cur.FilterSubjects = nil
	cur.AckWait = want.AckWait
	cur.MaxDeliver = want.MaxDeliver
	cur.MaxAckPending = want.MaxAckPending
	return cur
}

func applyStream(ctx context.Context, js jetstream.JetStream, action string, cfg jetstream.StreamConfig) error {
	var err error
	switch action {
	case actionCreate:
		_, err = js.CreateStream(ctx, cfg)
	case actionUpdate:
		_, err = js.UpdateStream(ctx, cfg)
	default:
		return nil
	}
	if err != nil {
		return fmt.Errorf("topology: %s stream %s: %w", action, cfg.Name, err)
	}
	return nil
}

func applyConsumer(ctx context.Context, js jetstream.JetStream, action string, cfg jetstream.ConsumerConfig) error {
	var err error
	switch action {
	case actionCreate:
		_, err = js.CreateConsumer(ctx, consumerStream, cfg)
	case actionUpdate:
		_, err = js.UpdateConsumer(ctx, consumerStream, cfg)
	default:
		return nil
	}
	if err != nil {
		return fmt.Errorf("topology: %s consumer %s on %s: %w", action, cfg.Durable, consumerStream, err)
	}
	return nil
}

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}
