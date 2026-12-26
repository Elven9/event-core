# testkit plan (v0.1)

Status: final. Main design: [v0.1 design](../../v0.1-design.md)

## Responsibility
Starts a real nats-server inside the test process, with JetStream on and all streams and consumers provisioned. It serves event-core's own tests and the tests of repos that import event-core.
It does not: run in production code paths, or provide mocks or fakes.

## Interface
Package `github.com/Elven9/event-core/testkit`.
```go
type Server struct { /* wraps *server.Server */ }

// RunServer starts an embedded nats-server with JetStream, runs topology.Apply on it,
// and registers shutdown with t.Cleanup.
func RunServer(t testing.TB, opts ...Option) *Server

func (s *Server) URL() string          // nats://127.0.0.1:<port>; pass to client.Config.URL
func (s *Server) Restart(t testing.TB) // stop and start again on the same port and store dir

type Option func(*config)
func WithoutTopology() Option   // start empty, e.g. to test provisioning itself
func WithoutJetStream() Option  // implies WithoutTopology
```

## Behavior
- Listens on 127.0.0.1 on a random free port (port -1), so tests can run in parallel.
- JetStream store dir is `t.TempDir()`, so each server gets a fresh store that is deleted after the test.
- RunServer waits until the server is ready for connections for up to 5 s, then calls `t.Fatalf`.
- Provisioning uses `internal/topology.Apply`, the same code as `cmd/provision`. Tests in other repos get the real streams and consumers without touching `internal/`.
- Restart keeps the store dir, so tests can check that JetStream data survives a broker restart.
- Server logging is off by default.
- testkit doesn't import `client`, so `client`'s own tests can use it without an import cycle.

## Errors
| Error | Meaning | What the caller does |
|-------|---------|----------------------|
| `t.Fatalf` from RunServer: "not ready" | Server didn't start within 5 s | Fix the environment; the test can't continue |
| `t.Fatalf` from RunServer: "provision" | topology.Apply failed | Fix the topology; the test can't continue |

## Implementation plan
1. Add the nats-server v2 dependency, used only from `testkit`.
2. Write RunServer, URL and cleanup; test that publish and subscribe work over a plain nats.go connection.
3. Run topology.Apply by default; test that JOBS, JOB_EVENTS and `worker-echo` exist.
4. Add Restart; test that a JetStream message survives a restart.
5. Add WithoutTopology and WithoutJetStream.

## Open questions
- Confirm the embedding API names (`server.NewServer`, `ReadyForConnections`) against the nats-server version we pick; not checked locally.
