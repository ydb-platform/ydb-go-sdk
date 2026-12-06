# Testing

## Unit tests (default)

```bash
go test -race ./...
```

Within a test file, place test functions first. Put helper functions, fixtures, recording implementations, mocks, and other support code after the tests.

Integration tests in `tests/integration/` are excluded automatically (`//go:build integration`).

> Note: `CONTRIBUTING.md` documents `-tags fast` for unit-only runs, but that build tag does not exist. Default `go test ./...` is correct.

## Test placement for Arcadia

When adding tests or examples, check both the existing internal tests (`package p`) and external tests (`package p_test`). Arcadia cannot link the test variant of `p` if an external test imports another package that depends on `p`, even indirectly. Adding the first internal test can break an existing external example.

- If all tests can use the public API, keep them in `p_test`.
- If tests need private state, keep those in `p` and put scenarios that import higher-level clients in a separate directory. For example, topic scenarios using the SDK driver and mock server live in `internal/topic/topicmock`.
- Check that shared helpers and mocks are built wherever their callers are built. Arcadia can exclude individual test files even when local Go tests pass. Keep shared fixtures separate from selectively built suites.

## Integration tests

```bash
go test -race -tags integration ./tests/integration
```

Requires running YDB and environment variables (see `environment.md`):

| Variable | Purpose |
|----------|---------|
| `YDB_CONNECTION_STRING` | Insecure gRPC DSN (default: `grpc://localhost:2136/local`) |
| `YDB_CONNECTION_STRING_SECURE` | TLS gRPC DSN (`grpcs://localhost:2135/local`) |
| `YDB_SSL_ROOT_CERTIFICATES_FILE` | CA for TLS tests |
| `YDB_SESSIONS_SHUTDOWN_URLS` | Rolling-restart / session shutdown tests |

Helpers: `tests/integration/helpers_test.go`.

## CI parity

Before requesting review:

```bash
golangci-lint run ./...
go test -race ./...
```

Integration changes: run `-tags integration ./tests/integration` locally or rely on CI (skip with `no integration tests` label only when appropriate).

## Test libraries

`github.com/stretchr/testify`, `github.com/rekby/fixenv`, `go.uber.org/mock` — test-only dependencies in `go.mod`.
