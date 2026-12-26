# client plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
- **`client` (public):** the only package other repos call. Connect, push a job, subscribe to a job kind as a channel of deliveries, finish each delivery, and watch job lifecycle events as a channel.
- **`internal/bus` (internal):** routing, headers and publishing of proto events. Used by `client`, `internal/topology` and the exporter.

It does not: create streams or consumers ([provision](provision.md)), talk to object storage, decide which agent runs a job, or offer raw publish/subscribe to other repos (D2).

## Interface

### client
```go
package client // github.com/Elven9/event-core/client

type Config struct {
    URL           string        // default "nats://localhost:4222"
    Name          string        // required; client name and Ec-Source
    MaxReconnects int           // default -1 (forever)
    ReconnectWait time.Duration // default 2s
    Logger        *slog.Logger  // default slog.Default()
}

type Conn struct { /* unexported: *nats.Conn, jetstream.JetStream, config */ }

func Connect(ctx context.Context, cfg Config) (*Conn, error)
func (c *Conn) Close() error // drains: waits for pending publishes, then closes

// Push publishes a Job. The kind comes from the payload's (eventcore.v1.job) option.
func Push(ctx context.Context, c *Conn, payload proto.Message, opts ...PushOption) (jobID string, err error)
func WithJobID(id string) PushOption                // deterministic ID for idempotent push
func WithAttributes(a map[string]string) PushOption

// Subscribe receives jobs of the kind declared on T. The channel is closed when ctx is
// canceled and pulling has stopped.
func Subscribe[T proto.Message](ctx context.Context, c *Conn, opts ...SubscribeOption) (<-chan *Delivery[T], error)
func WithConcurrency(n int) SubscribeOption           // max unfinished deliveries; default 1, 1..256
func WithMaxRunTime(d time.Duration) SubscribeOption  // per delivery; default 1h
func WithShutdownGrace(d time.Duration) SubscribeOption // default 30s
func WithWorkerID(id string) SubscribeOption          // default "<hostname>-<pid>"

type Job[T proto.Message] struct {
    ID, Kind   string
    Attempt    uint32 // 1-based
    CreatedAt  time.Time
    Attributes map[string]string
    Payload    T
}

type Delivery[T proto.Message] struct {
    Job Job[T]
    // unexported: message, ctx, cancel, heartbeat, state
}
func (d *Delivery[T]) Context() context.Context
func (d *Delivery[T]) Done(results ...*eventcorev1.ObjectRef) error
func (d *Delivery[T]) Fail(err error) error

func Retry(err error, after time.Duration) error // retry after the given delay
func Permanent(err error) error                  // never retry

type JobEventType int
const (
    JobStartedEvent JobEventType = iota + 1
    JobCompletedEvent
    JobFailedEvent
)

type JobEvent struct {
    Seq    uint64 // JOB_EVENTS stream sequence; resume with FromSeq(Seq+1)
    ID     string // event ID (Ec-Id)
    Time   time.Time
    Source string
    Type   JobEventType
    // Exactly one is set, matching Type.
    Started   *eventcorev1.JobStarted
    Completed *eventcorev1.JobCompleted
    Failed    *eventcorev1.JobFailed
}

// Watch streams job lifecycle events. The channel is closed when ctx is canceled.
func Watch(ctx context.Context, c *Conn, opts ...WatchOption) (<-chan JobEvent, error)
func WatchKind[T proto.Message]() WatchOption        // repeatable; default: all kinds
func WatchTypes(types ...JobEventType) WatchOption   // default: all three
func FromNow() WatchOption                           // default
func FromSeq(seq uint64) WatchOption
func FromTime(t time.Time) WatchOption
func WithBuffer(n int) WatchOption                   // channel capacity; default 64, 1..4096
```

Usage, in an agent:
```go
jobs, err := client.Subscribe[*eventcorev1.SendEmailJob](ctx, conn, client.WithConcurrency(4))
for d := range jobs {
    go func() {
        refs, err := send(d.Context(), d.Job.Payload)
        if err != nil { _ = d.Fail(err); return }
        _ = d.Done(refs...)
    }()
}
```

Usage, in a service that wants results:
```go
events, err := client.Watch(ctx, conn,
    client.WatchKind[*eventcorev1.SendEmailJob](),
    client.WatchTypes(client.JobCompletedEvent),
    client.FromSeq(lastSeq+1))
for e := range events {
    handle(e.Completed.GetJobId(), e.Completed.GetResults())
    lastSeq = e.Seq // persist if you need to resume after a restart
}
```

### internal/bus
Headers (D7):
| Header | Value |
|--------|-------|
| `Ec-Spec` | `1` (metadata format version) |
| `Ec-Id` | event ID, UUIDv7 |
| `Ec-Type` | full proto name |
| `Ec-Time` | publish time, RFC 3339 with nanoseconds, UTC |
| `Ec-Source` | `Config.Name` |
| `traceparent` | W3C trace context, if the ctx has a span |
| `Nats-Msg-Id` | same as `Ec-Id`; only for stored events (JetStream dedup) |

```go
package bus // github.com/Elven9/event-core/internal/bus

type Meta struct {
    ID, Type, Source, Subject string
    Time                      time.Time
}
type Route struct {
    Type    string // full proto name
    Subject string // template, e.g. "job.run.{kind}"
    Stream  string // empty = not stored
}
type JobKind struct {
    Kind        string
    PayloadType string // full proto name
    MaxAttempts int    // option value, or 5
}

func Routes() []Route                         // all messages with (eventcore.v1.event)
func JobKinds() []JobKind                     // all messages with (eventcore.v1.job)
func KindOf(payload proto.Message) (JobKind, error)
func Publish(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, source string, msg proto.Message, id string) (Meta, error) // id "" = new UUIDv7
func ReadMeta(m *nats.Msg) (Meta, error)      // headers only, no body decoding
```

## Behavior

### Push
- Encodes the payload into `Job.payload`, sets `payload_type`, `kind` and `created_at`, and publishes with event ID = job ID.
- Waits at most 5 s (or the ctx deadline, if sooner) for the JetStream ack.
- Pushing again with the same `WithJobID` within the dedup window (2 min, [provision](provision.md)) is accepted, but the job isn't queued twice.

### Subscribe
- Binds to the existing consumer `worker-<kind>`. It doesn't create or change consumers.
- **Pull loop.** It keeps at most `Concurrency` deliveries unfinished, meaning handed over but without `Done`/`Fail`. It only pulls when there is room.
- **For each message:**
  1. Decode the Job. If decoding fails or `payload_type` doesn't match T: publish `JobFailed{will_retry:false}`, terminate the message, and don't send it on the channel.
  2. Publish `JobStarted`. If this fails, log it and continue (best effort).
  3. Start heartbeats: an in-progress ack every 10 s (consumer AckWait is 30 s).
  4. Create the delivery context with timeout `MaxRunTime`. It isn't derived from Subscribe's ctx, so shutdown can give it a grace period.
  5. Send the delivery on the channel. The send blocks until it's received. If Subscribe's ctx is canceled before then, nak with no delay.

### Done and Fail
| Call | Event published | Message action |
|------|-----------------|----------------|
| `Done(refs...)` | `JobCompleted{results: refs}` | ack (waits for confirmation) |
| `Fail(Retry(err, d))`, attempts left | `JobFailed{will_retry:true}` | nak with delay `d` |
| `Fail(err)`, attempts left | `JobFailed{will_retry:true}` | nak with backoff: 1s, 5s, 30s, 2m, then 10m |
| `Fail(Permanent(err))`, or no attempts left | `JobFailed{will_retry:false}` | terminate |

- Both stop the heartbeat and cancel the delivery's context.
- If publishing `JobCompleted` fails, Done naks with no delay and returns `ErrNotRecorded`. The job runs again (at least once).
- `Fail(nil)` returns `ErrNilError` and leaves the delivery unfinished.

### When a delivery's context is canceled
| Cause | What happens | Done/Fail afterwards |
|-------|--------------|----------------------|
| `MaxRunTime` passed | `JobFailed{reason:"max run time exceeded"}`; nak with backoff, or terminate on the last attempt | `ErrExpired` |
| Heartbeats failing for longer than 30 s (e.g. lost connection) | No event; the message may already be redelivered elsewhere | `ErrExpired` |
| Shutdown grace passed | Nak with no delay | `ErrExpired` |

### Shutdown
- When Subscribe's ctx is canceled, the loop stops pulling and closes the channel. It doesn't wait for unfinished deliveries.
- Unfinished deliveries have `ShutdownGrace` to call Done or Fail. Then their contexts are canceled (table above).
- `Conn.Close` after that drains pending publishes.

### Watch
- Uses a JetStream ordered consumer on JOB_EVENTS: created by the client, short-lived, no acks, and removed by the server when the client goes away. It isn't part of [provision](provision.md) (D20).
- **Filter subjects** are every combination of the chosen types and kinds, e.g. `job.completed.send_email`. With no kinds chosen, it uses `job.<type>.*`. Verified on nats-server 2.15.4: a consumer with two filter subjects receives only the matching events, and an ordered consumer replays from a given start sequence.
- **Start position.** `FromNow` starts at new events only. `FromSeq`/`FromTime` replay stored events first. A sequence older than what the stream still keeps (7 days) starts at the oldest stored event; the gap shows as a jump in `Seq`.
- **Order and gaps.** Events arrive in stream order. Within one Watch call there are no gaps or repeats: after a reconnect, the ordered consumer continues from the last delivered sequence.
- **Duplicates across attempts.** At-least-once delivery means a job can produce more than one `JobCompleted` (for example, Done published the event but the ack was lost, so the job ran again). Watchers dedupe by `job_id`.
- **Backpressure.** The client stops fetching while the channel is full. A slow reader slows its own Watch only, never workers or other watchers.
- **Fan-out.** Every Watch call gets every matching event. Two replicas of the same service each get everything; v0.1 has no shared (load-balanced) watching.
- An event that fails to decode is logged and skipped; its `Seq` is still passed (so a resume point after it is safe).

### Connection loss
- Pulling pauses and resumes after reconnect. The channel stays open. The same holds for Watch.
- Errors at runtime are logged through `Config.Logger`; they aren't returned.

## Errors
| Error | Returned by | Meaning | What the caller does |
|-------|-------------|---------|----------------------|
| `ErrNotAJob` | Push, Subscribe, Watch (`WatchKind`) | The type has no `(eventcore.v1.job)` option | Use a payload type from `eventcorev1` |
| `ErrNoConsumer` | Subscribe | `worker-<kind>` doesn't exist | Run `cmd/provision` |
| `ErrNoStream` | Push | No stream for the subject | Run `cmd/provision` |
| `ErrPublishTimeout` | Push | No JetStream ack in time | Push again with the same job ID; dedup prevents duplicates |
| `ErrNotRecorded` | Done | JobCompleted couldn't be published; the job will run again | Nothing; the agent sees it again |
| `ErrExpired` | Done, Fail | The delivery's context was already canceled | Stop working on it |
| `ErrAlreadyFinished` | Done, Fail | Second call on the same delivery | Bug in the caller |
| `ErrNilError` | Fail | Fail called with nil | Bug in the caller |
| `ErrInvalidOption` | Connect, Subscribe, Watch | e.g. empty Name, Concurrency out of range | Fix the option |
| connect error (wrapped) | Connect | Couldn't reach NATS within the ctx deadline | Retry or fail startup |

## Implementation plan
1. `internal/bus`: Routes, JobKinds, KindOf from protoregistry, filling subject templates, headers, Publish, ReadMeta. Table tests for templates; testkit tests for stored and plain publish and for dedup.
2. `client`: Config, Connect, Close, Push. Test that a duplicate job ID is queued once.
3. `client.Subscribe`: pull loop with the concurrency limit, decode, heartbeats, delivery contexts. Tests (with the echo kind):
   - a delivery held for 3x AckWait isn't redelivered
   - the concurrency limit holds when nothing calls Done
4. Done and Fail: one test per row of the outcome table and of the cancellation table, plus `ErrAlreadyFinished` and `ErrNilError`.
5. Shutdown: a delivery finished within the grace period is acked; one that isn't is redelivered.
6. Watch. Tests:
   - live events arrive in order, filtered by kind and type
   - `FromSeq` replays stored events, then continues live
   - a broker restart (testkit `Restart`) in the middle causes no gaps or repeats
   - a full channel doesn't block a worker

## Open questions
None.
