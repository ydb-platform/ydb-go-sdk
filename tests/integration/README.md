# Package `integration`

Package `integration` contains only integration tests for `ydb-go-sdk`. All test files must have build tag
```go
//go:build integration
// +build integration
```
for run this test files as integration tests int github action `integration`.

Arrow tests and benchmarks live in a [separate Go module](arrow/README.md) so
Apache Arrow Go is not a dependency of the SDK module. Run them from
`tests/integration/arrow`; `go test -tags integration ./tests/integration`
does not include nested modules.

The `experiment` job runs the StrictSerializableRW tests against the nightly YDB image.
To run them locally, start a current `ydbplatform/local-ydb:trunk` container with
`YDB_ENABLE_STRICT_SERIALIZABLE_ISOLATION=true`, point `YDB_CONNECTION_STRING` at it, and run:

```sh
YDB_STRICT_SERIALIZABLE_ENABLED=1 go test -race -tags integration ./tests/integration -run '^TestQueryStrictSerializable'
```
