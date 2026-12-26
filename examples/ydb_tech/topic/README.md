# Topic examples for ydb.tech

This executable supplies the Go snippets in the topic reference on ydb.tech.
It uses the SDK from the root module and verifies management, payloads, codecs,
metadata, commits, transactional reads and writes, and autoscaling settings.

From the repository root, with a local YDB instance:

```sh
bash examples/ydb_tech/topic/run.sh
```

`YDB_CONNECTION_STRING` defaults to `grpc://localhost:2136/local`.
Topics have unique names and are removed on completion. The run has a two-minute deadline.
The client offset scenario stores the next offset for each topic and partition
in a separate YDB table. The example creates temporary tables for offsets and
interrupted batch processing and drops them during cleanup.
