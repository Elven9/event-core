package topology_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	_ "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1" // registers the echo kind
	"github.com/Elven9/event-core/internal/topology"
	"github.com/Elven9/event-core/testkit"
)

const testTimeout = 10 * time.Second

// defaultPools is the output of topology.Pools(nil).
var defaultPools = []string{"default"}

func TestApplyOnEmptyServerCreatesEverything(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)

	changes, err := topology.Apply(ctx, js, defaultPools, false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}

	assertAllActions(t, changes, "create")
	for _, want := range topology.Streams() {
		s, err := js.Stream(ctx, want.Name)
		if err != nil {
			t.Fatalf("stream %s: %v", want.Name, err)
		}
		got := s.CachedInfo().Config
		if got.Retention != want.Retention || got.MaxBytes != want.MaxBytes || got.MaxAge != want.MaxAge ||
			got.Discard != want.Discard || got.Duplicates != want.Duplicates || !slices.Equal(got.Subjects, want.Subjects) {
			t.Fatalf("stream %s config = %+v, want %+v", want.Name, got, want)
		}
	}
	c, err := js.Consumer(ctx, "JOBS", "worker-default_echo")
	if err != nil {
		t.Fatalf("consumer worker-default_echo: %v", err)
	}
	if got := c.CachedInfo().Config; got.FilterSubject != "job.run.default.echo" || got.MaxDeliver != 5 ||
		got.AckWait != 30*time.Second || got.MaxAckPending != 1000 || got.AckPolicy != jetstream.AckExplicitPolicy {
		t.Fatalf("consumer worker-default_echo config = %+v", got)
	}
}

func TestApplyTwiceLeavesEverythingUnchanged(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	apply(ctx, t, js)

	changes := apply(ctx, t, js)

	assertAllActions(t, changes, "unchanged")
}

func TestApplyUpdatesChangedMaxAge(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	apply(ctx, t, js)
	cfg := streamConfig(ctx, t, js, "JOBS")
	cfg.MaxAge = time.Hour
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		t.Fatalf("update stream: %v", err)
	}

	changes := apply(ctx, t, js)

	if got := find(t, changes, "stream", "JOBS"); got.Action != "update" || !slices.Equal(got.Diff, []string{"MaxAge"}) {
		t.Fatalf("JOBS change = %+v, want update of MaxAge", got)
	}
	if got := streamConfig(ctx, t, js, "JOBS").MaxAge; got != 7*24*time.Hour {
		t.Fatalf("JOBS MaxAge = %v after Apply, want 7 days", got)
	}
}

func TestApplyAddsReviewRequestedSubjectToOldJobEvents(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	createOldJobEvents(ctx, t, js)

	changes := apply(ctx, t, js)

	if got := find(t, changes, "stream", "JOB_EVENTS"); got.Action != "update" || !slices.Equal(got.Diff, []string{"Subjects"}) {
		t.Fatalf("JOB_EVENTS change = %+v, want update of Subjects", got)
	}
	want := []string{"job.started.>", "job.completed.>", "job.failed.>", "job.review_requested.>"}
	if got := streamConfig(ctx, t, js, "JOB_EVENTS").Subjects; !sameSet(got, want) {
		t.Fatalf("JOB_EVENTS subjects = %v after Apply, want %v", got, want)
	}
}

func TestApplyCreatesCodeImplementationConsumerWithMaxDeliverOne(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)

	apply(ctx, t, js)

	got := consumerConfig(ctx, t, js, "worker-default_code_implementation")
	if got.FilterSubject != "job.run.default.code_implementation" || got.MaxDeliver != 1 {
		t.Fatalf("consumer worker-default_code_implementation config = %+v, want filter job.run.default.code_implementation and MaxDeliver 1", got)
	}
}

func TestApplyCreatesResearchConsumerWithMaxDeliverFive(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)

	apply(ctx, t, js)

	got := consumerConfig(ctx, t, js, "worker-default_research")
	if got.FilterSubject != "job.run.default.research" || got.MaxDeliver != 5 {
		t.Fatalf("consumer worker-default_research config = %+v, want filter job.run.default.research and MaxDeliver 5", got)
	}
}

func TestApplyWithChangedRetentionFailsWithErrImmutableField(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:      "JOBS",
		Subjects:  []string{"job.run.>"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}

	_, err := topology.Apply(ctx, js, defaultPools, false)

	if !errors.Is(err, topology.ErrImmutableField) || !strings.Contains(err.Error(), "Retention") {
		t.Fatalf("Apply() error = %v, want ErrImmutableField naming Retention", err)
	}
}

func TestApplyUpdatesConsumerWhenMaxAttemptsChange(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	apply(ctx, t, js)
	c, err := js.Consumer(ctx, "JOBS", "worker-default_echo")
	if err != nil {
		t.Fatalf("consumer worker-default_echo: %v", err)
	}
	cfg := c.CachedInfo().Config
	cfg.MaxDeliver = 3
	if _, err := js.UpdateConsumer(ctx, "JOBS", cfg); err != nil {
		t.Fatalf("update consumer: %v", err)
	}

	changes := apply(ctx, t, js)

	if got := find(t, changes, "consumer", "worker-default_echo"); got.Action != "update" || !slices.Equal(got.Diff, []string{"MaxDeliver"}) {
		t.Fatalf("worker-default_echo change = %+v, want update of MaxDeliver", got)
	}
	c, err = js.Consumer(ctx, "JOBS", "worker-default_echo")
	if err != nil {
		t.Fatalf("consumer worker-default_echo: %v", err)
	}
	if got := c.CachedInfo().Config.MaxDeliver; got != 5 {
		t.Fatalf("worker-default_echo MaxDeliver = %d after Apply, want 5", got)
	}
}

func TestApplyDryRunOnEmptyServerReportsCreateAndCreatesNothing(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)

	changes, err := topology.Apply(ctx, js, defaultPools, true)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}

	assertAllActions(t, changes, "create")
	names := js.StreamNames(ctx)
	var got []string
	for name := range names.Name() {
		got = append(got, name)
	}
	if err := names.Err(); err != nil {
		t.Fatalf("list streams: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("streams after dry run = %v, want none", got)
	}
}

func TestUnknownListsUndefinedStreamsAndConsumers(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	apply(ctx, t, js)
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "EXTRA", Subjects: []string{"extra.>"}}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if _, err := js.CreateConsumer(ctx, "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-gone",
		FilterSubject: "job.run.gone",
		AckPolicy:     jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("create consumer: %v", err)
	}

	streams, consumers, err := topology.Unknown(ctx, js, defaultPools)
	if err != nil {
		t.Fatalf("Unknown() error = %v", err)
	}
	if !slices.Equal(streams, []string{"EXTRA"}) || !slices.Equal(consumers, []string{"worker-gone"}) {
		t.Fatalf("Unknown() = %v, %v, want [EXTRA], [worker-gone]", streams, consumers)
	}
}

func TestApplyWithPoolsCreatesConsumerPerPoolAndKind(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	pools := []string{"company", "default"}

	if _, err := topology.Apply(ctx, js, pools, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}

	for name, filter := range map[string]string{
		"worker-company_echo": "job.run.company.echo",
		"worker-default_echo": "job.run.default.echo",
	} {
		if got := consumerConfig(ctx, t, js, name); got.FilterSubject != filter {
			t.Fatalf("consumer %s filter = %q, want %q", name, got.FilterSubject, filter)
		}
	}
	changes, err := topology.Apply(ctx, js, pools, false)
	if err != nil {
		t.Fatalf("second Apply() error = %v", err)
	}
	for _, c := range changes {
		if c.Action != "unchanged" {
			t.Fatalf("second Apply() change %+v, want unchanged", c)
		}
	}
	find(t, changes, "consumer", "worker-company_echo")
}

func TestApplyLeavesOldPerKindConsumerAndUnknownListsIt(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	apply(ctx, t, js)
	if _, err := js.CreateConsumer(ctx, "JOBS", jetstream.ConsumerConfig{
		Durable:       "worker-echo",
		FilterSubject: "job.run.echo",
		AckPolicy:     jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("create consumer worker-echo: %v", err)
	}

	apply(ctx, t, js)

	if got := consumerConfig(ctx, t, js, "worker-echo"); got.FilterSubject != "job.run.echo" {
		t.Fatalf("worker-echo filter = %q after Apply, want job.run.echo", got.FilterSubject)
	}
	_, consumers, err := topology.Unknown(ctx, js, defaultPools)
	if err != nil {
		t.Fatalf("Unknown() error = %v", err)
	}
	if !slices.Contains(consumers, "worker-echo") {
		t.Fatalf("Unknown() consumers = %v, want worker-echo", consumers)
	}
}

func TestUnknownListsConsumersOfUnlistedPools(t *testing.T) {
	t.Parallel()
	ctx, js := emptyServer(t)
	if _, err := topology.Apply(ctx, js, []string{"company", "default"}, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}

	_, consumers, err := topology.Unknown(ctx, js, defaultPools)
	if err != nil {
		t.Fatalf("Unknown() error = %v", err)
	}
	if !slices.Contains(consumers, "worker-company_echo") || slices.Contains(consumers, "worker-default_echo") {
		t.Fatalf("Unknown() consumers = %v, want worker-company_echo and not worker-default_echo", consumers)
	}
}

func emptyServer(t *testing.T) (context.Context, jetstream.JetStream) {
	t.Helper()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	nc, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return ctx, js
}

func apply(ctx context.Context, t *testing.T, js jetstream.JetStream) []topology.Change {
	t.Helper()
	changes, err := topology.Apply(ctx, js, defaultPools, false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	return changes
}

func streamConfig(ctx context.Context, t *testing.T, js jetstream.JetStream, name string) jetstream.StreamConfig {
	t.Helper()
	s, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	return s.CachedInfo().Config
}

func consumerConfig(ctx context.Context, t *testing.T, js jetstream.JetStream, name string) jetstream.ConsumerConfig {
	t.Helper()
	c, err := js.Consumer(ctx, "JOBS", name)
	if err != nil {
		t.Fatalf("consumer %s: %v", name, err)
	}
	return c.CachedInfo().Config
}

// createOldJobEvents creates JOB_EVENTS as defined before
// job.review_requested.> was added: the current config with the old
// three subjects.
func createOldJobEvents(ctx context.Context, t *testing.T, js jetstream.JetStream) {
	t.Helper()
	for _, cfg := range topology.Streams() {
		if cfg.Name != "JOB_EVENTS" {
			continue
		}
		cfg.Subjects = []string{"job.started.>", "job.completed.>", "job.failed.>"}
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			t.Fatalf("create stream JOB_EVENTS: %v", err)
		}
		return
	}
	t.Fatal("topology.Streams() has no JOB_EVENTS")
}

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// assertAllActions checks that changes cover every defined stream and
// consumer and that all of them have action.
func assertAllActions(t *testing.T, changes []topology.Change, action string) {
	t.Helper()
	want := len(topology.Streams()) + len(topology.Consumers(defaultPools))
	if len(changes) != want {
		t.Fatalf("Apply() = %+v, want %d changes", changes, want)
	}
	for _, c := range changes {
		if c.Action != action || len(c.Diff) != 0 {
			t.Fatalf("change %+v, want action %q without diff", c, action)
		}
	}
	find(t, changes, "consumer", "worker-default_echo")
}

func find(t *testing.T, changes []topology.Change, kind, name string) topology.Change {
	t.Helper()
	for _, c := range changes {
		if c.Kind == kind && c.Name == name {
			return c
		}
	}
	t.Fatalf("Apply() = %+v, want a change for %s %s", changes, kind, name)
	return topology.Change{}
}
