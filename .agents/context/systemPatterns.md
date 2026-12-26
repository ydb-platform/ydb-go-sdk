# System Patterns

## Repository layout

```
ydb-go-sdk/
├── driver.go, with.go, sql.go    # ydb.Open, Driver, ydb.Option, database/sql driver
├── table/, query/, scheme/, topic/ # public service client packages (+ types/options/result)
├── coordination/, discovery/, scripting/, operation/, ratelimiter/
├── config/, balancers/, credentials/, retry/, sugar/, trace/
├── log/, metrics/, spans/        # trace adapters
├── internal/                     # implementations (unstable; do not expose in public API)
├── tests/integration/            # //go:build integration
├── examples/                     # separate go.mod
└── .agents/                      # agent workspace
```

Public packages define interfaces and option types. Implementations live under `internal/<service>/` and are wired in `driver.go`.

## Driver lifecycle

### Entry points

| API | File | Role |
|-----|------|------|
| `ydb.Open(ctx, dsn, opts...)` | `driver.go` | Parse DSN, apply `ydb.Option`s, connect, return `*Driver` |
| `ydb.New(ctx, opts...)` | `driver.go` | Same without DSN in args (endpoint/database from options) |
| `sql.Open("ydb", dsn)` | `sql.go` | Registers `database/sql` driver; uses same `Driver` underneath |
| `ydb.Connector(driver)` | `internal/xsql` | Wrap native driver for `sql.OpenDB` |

`ydb.Option` functions (`with.go`) mutate `*Driver` before connect: credentials, balancer, trace, timeouts, table/query config, etc.

### `connect()` sequence (`driver.go`)

```
driverFromOptions()
  → apply env defaults (YDB_SSL_ROOT_CERTIFICATES_FILE, YDB_LOG_SEVERITY_LEVEL)
  → apply user opts
  → build config.Config

connect(ctx)
  1. conn.NewPool(ctx, config)           # gRPC connection pool (if not preset)
  2. balancer.New(ctx, config, pool)     # discovery + endpoint selection
  3. metaBalancer.meta = config.Meta()   # request metadata (database, credentials hints)
  4. xsync.OnceValue per service client  # lazy init on first Table()/Query()/...
```

Service clients are **lazy**: `d.Table()` calls `d.table.Must()` which runs the `OnceValue` factory only once.

### `balancerWithMeta` — shared RPC transport

Balanced service clients receive the same `*balancerWithMeta` (implements `grpc.ClientConnInterface`):

- `Invoke()` / `NewStream()` inject `meta.Meta` into context, then delegate to `internal/balancer.Balancer`.
- `Balancer.acquireConn` selects an endpoint from the current discovery snapshot. Its `conn.Conn` executes the RPC.
- On stream/call errors that indicate a bad connection, the endpoint may be **banned** (pessimization) until the next successful discovery update or local long poll deadline.

Route service RPCs through the balancer. Discovery uses the bootstrap paths described below.

## Two pool layers

### 1. gRPC connection pool (`internal/conn/pool.go`)

- The pool shares one `*grpc.ClientConn` per `endpoint.Key` (address, node ID, host override). Drivers created with `Driver.With` can share a pool.
- `Pool.Get` takes a reference and returns a fresh immutable `*conn.Conn` with the shared pool entry, discovery metadata and trace hooks. It handles SDK error conversion and RPC tracing.
- `grpc.NewClient` creates the channel without network I/O. The first RPC starts dialing. gRPC handles reconnects and releases idle transports. A positive `WithConnectionTTL` overrides the default 30-minute idle timeout. Active streams prevent idle shutdown even between messages.
- The first RPC checks that the entry is still in the pool and creates the channel under the entry’s write lock. Other endpoints can initialize independently. Later RPCs read the shared channel under the entry’s read lock. Unused endpoints start no gRPC goroutines.
- Concurrent first RPCs to different endpoints can race in grpc-go v1.78.0 when sharing `grpc.WithMaxCallAttempts(n)` with `n < 2`. Omit the option or pass the default `5` explicitly. Track [grpc-go#9703](https://github.com/grpc/grpc-go/pull/9703) separately from lazy initialization. Once a compatible release includes the fix, update grpc-go and verify concurrent first use with `-race` before removing this workaround.
- Keep custom `TransportCredentials.Info()` fast. `grpc.NewClient` runs synchronously without a context. RPCs and `State()` on the same entry wait for initialization, so an RPC can return after its deadline. Discovery publishes the snapshot before releasing old entries. A slow constructor can delay subsequent releases and the next discovery attempt.
- The DSN scheme controls transport security. Background discovery resolves `ydb:///host:port` through the SDK's DNS wrapper. Pooled endpoints normally use `host:port`. The SDK leaves transient DNS retries to gRPC. It does not probe channel-local resolvers for opaque targets or replace shared channels on resolver startup errors. See `config.WithGrpcOptions` for custom resolver limitations.
- `Pool.Put` decrements the reference count under the same mutex that protects the map. The last release removes the entry under lock and closes the channel after unlocking. Closing interrupts outstanding RPCs.

### Driver connection metrics

- `OnConnStateChange` follows each physical transport. gRPC reports `ConnBegin` (Created → Online) and `ConnEnd` (Online → Destroyed). `driver.conns` counts open transports. A channel can outlive several transports.
- Bans belong to the balancer. `OnConnBan` and `driver.conn.banned` report ban events. The driver no longer emits the deprecated `OnConnDial` and `OnConnPark` events.

### 2. YDB session pool (`internal/pool/pool.go`)

- Generic pool used by **table** and **query** clients for YDB `Session` objects.
- Configurable: limit, warm-up size, idle TTL, usage limit/TTL, create/delete timeouts.
- `MustDelete` predicate drops sessions on `xerrors.MustDeleteTableOrQuerySession(err)`.

Table and query each maintain their own session pool instance inside `internal/table.Client` / `internal/query.Client`.

Query additionally has **implicit** session pool for server-side session management (see `internal/query/client.go`).

### Session-pool reuse and expiration

- Session expiration is lazy: idle TTL, usage TTL, and usage-limit checks run while an item is acquired from the pool. There is no background idle-session reaper in `internal/pool`.
- LIFO reuse must not starve older sessions from expiration checks. Inspect the oldest item for configured expiry before the normal LIFO or node-hint selection, without running its liveness predicate merely for inspection.
- The idle container supports efficient removal from both ends while preserving its length, limit, clear, LIFO, and node-specific semantics.

### Session metrics: client state vs server state

- SDK session and pool metrics describe client lifecycle and pool state; they do not prove that a session was deleted on the server.
- Diagnose server-session leaks with server-side active-session metrics, correlated with SDK pool state and session RPC activity.

## Balancer and discovery (`internal/balancer/`)

The balancer uses a separate bootstrap channel for initial and background `ListEndpoints` calls.
It applies the policy to fresh metadata, acquires pool references, publishes the new snapshot, then releases the previous references.
If channel creation fails, the RPC returns the error and the balancer applies its usual endpoint ban policy.
A discovery refresh or local long-poll deadline can make the same endpoint eligible again. Correct malformed addresses at the discovery source. The SDK keeps no permanent list of failed targets. With a soft node preference, fallback applies during selection. A subsequent channel construction failure ends that RPC.
Discovery determines membership even if every replacement later fails channel creation. The SDK does not retain the old snapshot to validate replacements. Creating a channel would start gRPC goroutines without proving reachability.
Removed nodes leave routing on the first successful update, without quarantine.
Removing a node can interrupt an RPC that already selected it.

A nonempty snapshot hash switches the worker from periodic discovery to consecutive long polls.
On a local one-minute poll deadline the worker reuses the hash and clears bans in the current snapshot.
It preserves channels, load and endpoint metadata. Only a new response runs address mapping and local DC detection.
An empty response hash restores periodic discovery. After a discovery error the worker retries without a hash using backoff.
The worker applies every successful response and passes its opaque hash back to the server.
Long polls start at least 250 ms apart. Two consecutive poll errors postpone polling for one discovery interval.

User-facing presets: `balancers/RandomChoice`, `SingleConn`, `PreferNearestDC`, `PreferNearestDCWithFallBack`.

Configured via `config.WithBalancer(...)` or `ydb.WithBalancer(...)`.

### Selection policy and runtime health

Balancer configuration is one concrete immutable `policy.Policy`. Preference constructors append a predicate to
the policy. Each predicate classifies an endpoint as preferred, fallback, or excluded. `Policy.Prioritize` assigns one
bit per fallback-capable stage in pipeline construction order: an inner constructor gets the least significant bit and
each outer constructor gets the next bit, so outer preferences dominate inner ones. Preferred contributes `0`,
fallback contributes `1 << stage`, and excluded endpoints do not participate in policy-based selection.

```text
PreferNearestDCWithFallBack(PreferLocationsWithFallback(RandomChoice(), "A", "B"))
  → stages: Locations{A,B} at bit 0, NearestDC at bit 1
  → priorities: nearest+A/B=0, nearest+other=1, remote+A/B=2, remote+other=3
```

Strict `Prefer*` constructors exclude non-matching endpoints, preserving their existing fail-fast behavior.
`*WithFallback` constructors retain non-matching endpoints in a lower-priority bucket. Any strict exclusion in a
composed pipeline wins immediately. `balancers.WithNodeID` still bypasses these policy decisions.

### RPC selection, load and bans

For node pins, `connByNodeID` intentionally keeps the [last address in discovery order](../../internal/balancer/connections_state_test.go#L68-L93) for each `NodeID`.
A `NodeID` identifies one `ydbd` process. When it advertises both TLS and plaintext ports, discovery
[keeps only the port matching the driver's TLS mode](../../internal/discovery/discovery_test.go#L236-L270).
A second gRPC connection to another port would reach the same session owner and provide no failover if that process stops.

1. `balancers.WithNodeID` tries the requested unbanned node first, bypassing policy and P2C. If unavailable, it falls back to normal selection. Internal callers can request a strict pin with `endpoint.WithFallback(false)`, which returns `ErrNoEndpoints` when the node is missing or banned.
2. `connectionsState.Refresh` selects the best priority group with unbanned candidates. If all eligible nodes are banned, the active set is empty and ordinary requests can probe any eligible endpoint from the last discovery. Banning an endpoint preserves the active target. With no eligible endpoints, ordinary requests return `ErrNoEndpoints`.
3. With multiple candidates, power of two choices (P2C) samples two distinct endpoint keys at random and picks the one with fewer in-flight RPCs. A stream counts until it finishes.
4. Balancers sharing a pooled gRPC channel share its load counter. Each balancer tracks its own bans. A successful refresh clears bans and preserves load counters for retained endpoints. Bans change local selection without interrupting discovery. The balancer immediately tries to replace a banned active node using the priorities from the last successful discovery. If no healthy eligible spare is available, the banned node leaves its slot vacant. Clearing bans restores higher-priority nodes and keeps active nodes among equal candidates. `SingleConn` skips bans and periodic discovery.

The active set starts with up to two eligible endpoints and grows with this balancer’s concurrent RPCs. A positive `WithMaxConnections` caps growth. Temporary endpoint shortages preserve the target. Once per minute at most, successful discovery (including a normal long-poll timeout) reduces it by a quarter, at least one endpoint, after a full interval below 15 concurrent RPCs per target endpoint. It never shrinks below the initial size.
After a YDB `UNAVAILABLE` operation response, consecutive retries prefer untried nodes in the best active priority group, then eligible peers of the same priority outside the set up to the configured limit. This does not change bans, pins or the target.
A strict preference or the active set limit can exclude a node from normal selection. A pin can open its channel outside the active set.
The balancer holds a pool reference for every discovered endpoint. RPC selection reads the published snapshot. Growth tries the discovery update lock once so RPCs can keep using the current set during an update. Moving an endpoint out of the active set keeps its reference, so an outstanding RPC can finish.
A channel created by a pin or an earlier selection can outlive its active membership. gRPC idle mode releases transports while the channel remains allocated. Discovery removal or balancer shutdown releases the reference.

Compatibility tests must keep existing public constructor expressions source-usable and verify persisted
`balancers.FromConfig(string)` values. Serialized `fallback=false` retains strict exclusion, while `fallback=true`
retains lower-priority fallback selection.

`Driver.Discovery()` exposes a separate discovery client (uses bootstrap connection from pool, not the main balancer loop).

## Service client map

| `Driver` accessor | Public package | Internal impl | Session pool? | Notes |
|-------------------|----------------|---------------|---------------|-------|
| `Table()` | `table/` | `internal/table/` | Yes | `Do`/`DoTx`, bulk ops |
| `Query()` | `query/` | `internal/query/` | Yes (+ implicit) | Streaming `ResultSets`, `Do`/`DoTx` |
| `Scheme()` | `scheme/` | `internal/scheme/` | No | Directory, describe path |
| `Topic()` | `topic/` | `internal/topic/` | No | Reader/writer/listener; own connection semantics |
| `Coordination()` | `coordination/` | `internal/coordination/` | No | Semaphores, distributed locks |
| `Scripting()` | `scripting/` | `internal/scripting/` | No | YQL scripts (legacy path) |
| `Ratelimiter()` | `ratelimiter/` | `internal/ratelimiter/` | No | Quota control |
| `Discovery()` | `discovery/` | `internal/discovery/` | No | Endpoint discovery API |
| `Operation()` | `operation/` | `operation/` | No | Long-running ops (experimental) |

`database/sql` path: `internal/xsql` connector acquires table sessions via the same table client stack.

## Do / DoTx pattern

Canonical pattern for **table** and **query** (public API mirrors internal):

```go
err := db.Query().Do(ctx, func(ctx context.Context, s query.Session) error {
    rs, err := s.Query(ctx, "SELECT 1")
    if err != nil { return err }
    defer func() { _ = rs.Close(ctx) }()
    // ...
    return nil  // success → exit retry loop
}, query.WithIdempotent())
```

Internal flow (`internal/table/client.go`, `internal/query/client.go`):

```
Do(ctx, op, opts)
  → merge retry options (label, idempotent, backoff, trace)
  → retry loop (retry.Retry / do+backoff)
      → sessionPool.Get(ctx)     # acquire Session
      → op(ctx, session)         # user callback
      → on error: classify retryable, maybe delete session, retry
      → on success: return nil
```

`DoTx`: acquire session → `BeginTransaction` → user op → `Commit` (rollback on error). Retries whole transaction when safe.

**Rules for agents:**

- Return non-nil error from callback to trigger retry; nil means success.
- Use `WithIdempotent()` for operations safe to repeat.
- Always `Close()` result sets / streams in callback.
- Unbounded `context.Context` can retry indefinitely — use deadlines.

## Retry package (`retry/`)

- `retry.Retry()` — core loop with fast/slow backoff (`internal/backoff`).
- `xerrors.Retryable(err)` — mark errors for retry.
- `retry/budget/` — optional retry budget from driver config.
- Wired into `Do`/`DoTx` and balancer discovery.

## Trace and codegen

- Callback structs in `trace/` (per service).
- `go generate ./trace` → `*_gtrace.go` wrappers in public and internal packages.
- `internal/cmd/gstack/` — `stack.FunctionID` for trace spans.
- CI `check-codegen.yml` enforces clean generated diff.

## `database/sql` integration

- Driver registered as `"ydb"` in `sql.go`.
- `internal/xsql/connector.go` — `CreateSession` uses native table client; balancing happens at session creation.
- See `SQL.md` for DSN params, balancing, and connector options.

Topic / multiwriter details (load only when needed): [`topicContext.md`](topicContext.md), [`topicMultiwriterContext.md`](topicMultiwriterContext.md).

## Adding a new RPC surface

1. Confirm protobuf in `ydb-go-genproto`.
2. Add `internal/grpcwrapper/` or service-specific raw client methods.
3. Implement `internal/<service>/client.go` using `balancerWithMeta` as `grpc.ClientConnInterface`.
4. Expose public package with stable types; add `trace/` callbacks + regenerate.
5. Wire lazy `xsync.OnceValue` factory in `driver.go` `connect()`.
6. Unit tests co-located; `tests/integration/` if server interaction needed.

Checklist and coding anti-patterns: [`.agents/rules/coding-standards.md`](../rules/coding-standards.md).
