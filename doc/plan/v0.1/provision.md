# provision plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
- `internal/topology` package: the Go definition of all JetStream streams and per-kind consumers, plus `Apply`, which creates or updates them.
- `cmd/provision`: a CLI that runs `Apply` against a server.

Safe to run any number of times. It does not: create KV buckets, or delete streams or consumers.

## Interface
```go
package topology // github.com/Elven9/event-core/internal/topology

func Streams() []jetstream.StreamConfig
func Consumers() []jetstream.ConsumerConfig // one per bus.JobKinds() entry, all on JOBS

type Change struct {
    Kind   string // "stream" | "consumer"
    Name   string
    Action string // "create" | "update" | "unchanged"
    Diff   []string // changed fields, for update
}

// Validate, with no network:
//   - every route from bus.Routes() points to a defined stream, and its subject
//     (placeholders as "*") is covered by that stream's subjects
//   - job kinds are valid and unique
func Validate() error

// Apply runs Validate, then creates or updates every stream and then every consumer.
// With dryRun it only computes changes.
func Apply(ctx context.Context, js jetstream.JetStream, dryRun bool) ([]Change, error)
```

CLI:
```
provision [--nats-url nats://localhost:4222] [--dry-run] [--timeout 30s]
  env NATS_URL overrides the default URL; the flag wins over the env.
  exit 0: done (or dry run ok); 1: validation error; 2: server or connection error
```
Prints one line per stream and consumer: `<kind> <name> <action> [fields]`. Also prints a warning for each stream on the server, and each consumer on JOBS, that isn't defined here (left as is).

## Behavior
Streams in v0.1:
| Field | JOBS | JOB_EVENTS |
|-------|------|------------|
| Subjects | `job.run.>` | `job.started.>`, `job.completed.>`, `job.failed.>` |
| Retention | WorkQueue | Limits |
| Storage | File | File |
| Replicas | 1 | 1 |
| MaxAge | 7 days | 7 days |
| MaxBytes | 512 MiB | 384 MiB |
| Discard | New (Push fails when full) | Old |
| Duplicates window | 2 min | 2 min |

Consumers, one per job kind:
| Field | Value |
|-------|-------|
| Durable name | `worker-<kind>` |
| Stream | JOBS |
| Filter subject | `job.run.<kind>` |
| Ack policy | explicit |
| AckWait | 30 s (the client sends heartbeats every 10 s) |
| MaxDeliver | the kind's `max_attempts` (default 5) |
| MaxAckPending | 1000 |
| Deliver policy | all |

- The filters don't overlap, as WorkQueue streams require.
- A removed job kind leaves its consumer on the server. It's reported as a warning, not deleted.
- Updates that NATS can't apply in place (e.g. stream retention or storage) fail with exit code 2 and name the field. They are fixed by hand.
- An empty server and a server that is already up to date both end with exit code 0.
- **The sum of all streams' MaxBytes must fit the server's `max_file_store`** (1 GB in [deploy](deploy.md)). JetStream reserves MaxBytes when a stream is created and refuses streams that don't fit, with `insufficient storage resources available (10047)`. Provision reports that as a server error (exit 2).
- **Verified on nats-server 2.15.4** (the dev test server, with throwaway `ECTEST_*` streams that were deleted afterwards): the 10047 refusal above; a second consumer with an overlapping filter on a WorkQueue stream is refused with `filtered consumer not unique on workqueue stream (10100)`; publishing the same `Nats-Msg-Id` twice stores one message.

## Errors
| Error | Meaning | What the caller does |
|-------|---------|----------------------|
| `ErrUncoveredRoute` | An event's subject isn't covered by its stream, or the stream isn't defined | Fix the schema or `Streams()` |
| `ErrInvalidKind` | A job kind is invalid or duplicated | Fix the schema |
| `ErrImmutableField` | Change to a field that can't be updated | Migrate by hand (new stream, or delete and recreate) |
| connection error | Couldn't reach NATS within `--timeout` | Check the URL and that NATS is up |

## Implementation plan
1. `Streams()`, `Consumers()` and `Validate()`. Unit tests: the current schema validates; an uncovered route fails; a duplicate kind fails.
2. `Apply` with dry run. testkit tests:
   - an empty server → everything is created
   - a second run → everything unchanged
   - changed MaxAge → update
   - changed retention → `ErrImmutableField`
   - a kind's `max_attempts` changes → the consumer is updated
3. `cmd/provision` flags, output and exit codes.

## Open questions
- Are the limits (7 days, 512/384 MiB, MaxAckPending 1000) right for expected volume? They're placeholders until there are numbers.
