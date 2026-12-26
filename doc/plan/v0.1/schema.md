# schema plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
Defines, in protobuf, every event message and every job payload message, the custom options that route events and name job kinds, and how Go code is generated from them.
It does not: define stream or consumer configuration (see [provision](provision.md)), or carry metadata like event ID or time (headers, see [client](client.md)).

## Interface
Layout:
```
proto/eventcore/v1/options.proto      # EventOptions and JobOptions extensions
proto/eventcore/v1/common.proto       # ObjectRef
proto/eventcore/v1/job.proto          # Job, JobStarted, JobCompleted, JobFailed
proto/eventcore/v1/job_<kind>.proto   # one file per job payload message
proto/eventcoretest/v1/echo.proto     # test-only job payload
buf.yaml, buf.gen.yaml
gen/go/eventcore/v1/*.pb.go           # generated, committed, public
internal/gen/go/eventcoretest/v1/     # generated, committed, internal
```
Go package: `github.com/Elven9/event-core/gen/go/eventcore/v1`, package name `eventcorev1`. Only Go code is generated (D14).

```proto
// options.proto
syntax = "proto3";
package eventcore.v1;
import "google/protobuf/descriptor.proto";

message EventOptions {
  // Subject template. Tokens are separated by dots; a token can be a placeholder {field},
  // where field is a top-level string field of the same message.
  string subject = 1;
  // Name of the JetStream stream that stores the event. Empty means plain NATS (not stored).
  string stream = 2;
}

message JobOptions {
  string kind = 1;          // unique across all payload messages
  uint32 max_attempts = 2;  // 0 means the default, 5; at most 20
}

extend google.protobuf.MessageOptions {
  EventOptions event = 51000;
  JobOptions job = 51001;
}
```

```proto
// common.proto
message ObjectRef {
  string bucket = 1;
  string key = 2;
  string etag = 3;
  int64 size_bytes = 4;
  string content_type = 5;
}
```

```proto
// job.proto
message Job {
  option (event) = { subject: "job.run.{kind}" stream: "JOBS" };
  string id = 1;                       // UUIDv7, also the event ID
  string kind = 2;
  string payload_type = 3;             // full proto name of the payload message
  bytes payload = 4;                   // payload message, proto-encoded
  google.protobuf.Timestamp created_at = 5;
  map<string, string> attributes = 6;  // e.g. correlation IDs; not used for routing
}

message JobStarted {
  option (event) = { subject: "job.started.{kind}" stream: "JOB_EVENTS" };
  string job_id = 1;
  string kind = 2;
  uint32 attempt = 3;                  // 1-based
  string worker_id = 4;
  map<string, string> attributes = 5;  // copied from Job, for correlation by watchers
}

message JobCompleted {
  option (event) = { subject: "job.completed.{kind}" stream: "JOB_EVENTS" };
  string job_id = 1;
  string kind = 2;
  uint32 attempt = 3;
  string worker_id = 4;
  google.protobuf.Duration duration = 5;   // time from handing the job over to Done
  repeated ObjectRef results = 6;
  map<string, string> attributes = 7;  // copied from Job
}

message JobFailed {
  option (event) = { subject: "job.failed.{kind}" stream: "JOB_EVENTS" };
  string job_id = 1;
  string kind = 2;
  uint32 attempt = 3;
  string worker_id = 4;
  google.protobuf.Duration duration = 5;
  string reason = 6;                   // error text, at most 1024 bytes
  bool will_retry = 7;
  map<string, string> attributes = 8;  // copied from Job
}
```

v0.1 ships no production payload messages (D19). The example shows the format a job kind will follow:
```proto
// job_<kind>.proto
message SendEmailJob {
  option (job) = { kind: "send_email" max_attempts: 3 };
  ...
}
```

Test-only payload, in package `eventcoretest.v1`: `EchoJob { option (eventcore.v1.job) = { kind: "echo" }; string text = 1; }`. It is used by event-core's own tests and is registered only when its internal Go package is imported.

## Behavior
- **Rules for subject templates** (checked by `internal/bus` and by provision):
  - A placeholder token is `{name}`, where `name` is a top-level `string` field.
  - At publish time, a placeholder's value must match `^[a-z0-9][a-z0-9_-]{0,62}$` (so no dots and no wildcards).
  - Literal tokens must match `^[a-z0-9_-]+$`.
- **Job kinds** follow the placeholder-value pattern, and are unique.
- **A message has at most one of** `(event)` and `(job)`. Payload messages aren't events and are never published on their own.
- **Event type name** = full proto name, e.g. `eventcore.v1.JobCompleted`. It goes in the `Ec-Type` header.
- **All messages live in this repo** (D13, D16).
- **Generated code is committed** so importers don't need buf.

## Errors
None at runtime; problems are caught in CI and tests:
| Check | Fails when |
|-------|-----------|
| `buf lint` | style rules (default buf lint set) |
| `buf breaking` against main | a field is removed, renumbered or retyped in `v1` |
| `buf generate` + `git diff --exit-code` | generated code is out of date |
| registry test | a template names a non-string field, a kind is invalid or duplicated, or a message has both options |

## Implementation plan
1. Set up buf v2 config: lint DEFAULT, breaking FILE, protoc-gen-go output to `gen/go` and `internal/gen/go`.
2. Write options, common and job protos, and the echo test payload; generate.
3. Add the CI checks above.
4. Registry test: every `(event)` and `(job)` option across both packages follows the rules above.

## Open questions
None.

Note: extension numbers 51000 and 51001 are in the range reserved for in-house use; fine because the schemas aren't shared outside this setup (D13).
