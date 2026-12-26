# exporter plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
`cmd/exporter`: subscribes to all event traffic over plain NATS and exposes Prometheus metrics.
It does not: store events, use JetStream consumers, or catch up on events missed while it was down (D12).

## Interface
```
exporter [--nats-url nats://localhost:4222] [--listen :9108]
  env NATS_URL overrides the default URL; the flag wins over the env.
HTTP:
  GET /metrics   Prometheus format
  GET /healthz   200 when connected to NATS, 503 otherwise
```

Metrics:
| Name | Type | Labels | Source |
|------|------|--------|--------|
| `eventcore_events_total` | counter | `type`, `source` | headers |
| `eventcore_event_bytes_total` | counter | `type` | body size |
| `eventcore_event_lag_seconds` | histogram | `type` | receive time minus `Ec-Time` |
| `eventcore_jobs_total` | counter | `kind`, `outcome` | decoded job events |
| `eventcore_job_duration_seconds` | histogram | `kind`, `outcome` | `duration` in JobCompleted/JobFailed |
| `eventcore_unrecognized_messages_total` | counter | none | messages without `Ec-Type` |
| `eventcore_exporter_dropped_messages_total` | counter | none | NATS slow-consumer drops |

`outcome` values: `started`, `completed`, `retry` (JobFailed with will_retry), `failed` (JobFailed without will_retry).

## Behavior
- One subscription on `>`. Skips subjects that start with `$` or `_INBOX.` without counting them.
- Uses `internal/bus`'s `ReadMeta` for headers. Only job lifecycle events are decoded.
- `type` values not in `internal/bus`'s `Routes()` are labelled `unknown`, so labels stay bounded. `source` and `kind` are not capped in v0.1.
- Pending limits on the subscription: 1,000,000 messages or 256 MiB. Messages over that are dropped by NATS and counted.
- Lag histogram buckets: 1ms, 10ms, 100ms, 1s, 10s, 60s. Duration buckets: 0.1s, 1s, 10s, 60s, 300s, 900s, 3600s. Lag depends on clocks being in sync.
- Runs as a single instance. Two instances would each count all traffic, and dashboards would double.
- Reconnects forever. While disconnected, events are missed and `/healthz` returns 503.

## Errors
| Error | Meaning | What the operator does |
|-------|---------|------------------------|
| exits at startup: listen failed | Port in use | Change `--listen` |
| `/healthz` 503 | Not connected to NATS | Check NATS; the exporter reconnects by itself |
| rising dropped counter | Exporter too slow for the traffic | Give it more CPU; consider JetStream consumers in a later version |

## Implementation plan
1. Subscription, header parsing, `events_total`, `event_bytes_total`, `unrecognized`.
2. Decoding of job events: `jobs_total` and `job_duration_seconds`.
3. Lag histogram, dropped counter, `/healthz`.
4. testkit test: push and finish echo jobs through `client` and check the counters on `/metrics`.
5. Dockerfile; add it to [deploy](deploy.md).

## Open questions
- Should `source` be dropped as a label if the number of services grows large?
