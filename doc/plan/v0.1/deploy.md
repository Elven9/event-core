# deploy plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
A `deploy/docker-compose.yml` in this repo that runs a single NATS instance with JetStream, for local development and early environments.
It does not: cluster NATS, run RustFS, run the dispatcher or agents, or handle production secrets.

## Interface
Services:
| Service | Image | Ports | Notes |
|---------|-------|-------|-------|
| `nats` | `nats:2.15.4-alpine3.25` (D21) | `0.0.0.0:4222` (clients), `0.0.0.0:8222` (monitoring) | config file `deploy/nats.conf` (below) |
| `provision` | built from `cmd/provision` | none | one-off; runs `provision` once `nats` is healthy, then exits |
| `exporter` | built from `cmd/exporter` | 9108 | starts after `provision` has finished successfully |

Volume `nats-data` mounted at `/data`, so JetStream data survives container restarts.

`deploy/nats.conf`:
```
server_name: event-core
listen: 0.0.0.0:4222
http: 0.0.0.0:8222
jetstream {
  store_dir: /data
  max_memory_store: 256MB
  max_file_store: 1GB     # must hold the sum of all streams' MaxBytes (provision)
}
```

## Behavior
- `docker compose up` gives a broker at `nats://localhost:4222` and monitoring at `http://localhost:8222`.
- The healthcheck calls `http://localhost:8222/healthz`; dependent services wait until it is healthy.
- No auth (D22). Ports are published on all host interfaces, so other hosts reach NATS at `nats://<host>:4222`; services in the same compose network use `nats://nats:4222`. Anyone who can reach the host can use NATS; keep the host on a trusted network until auth is added (a later version).
- Streams and consumers are created by the `provision` service on every `docker compose up`. That's safe because provisioning can run any number of times ([provision](provision.md)).

## Errors
| Error | Meaning | What the caller does |
|-------|---------|----------------------|
| nats unhealthy | JetStream couldn't start (e.g. the volume isn't writable) | Check the container logs and volume permissions |

## Implementation plan
1. Compose file with the `nats` service, volume and healthcheck.
2. Check that a client can connect and that JetStream data survives `docker compose restart nats`.
3. Add the `provision` and `exporter` services once they're built; check that `exporter` waits for `provision` to finish successfully.

## Open questions
None.
