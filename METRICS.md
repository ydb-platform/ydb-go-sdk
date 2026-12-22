# Topic reader and listener metrics

Pull readers and listeners report three cumulative counters for message counts and received bytes. Listeners also report session errors. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Counter | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Listener session failures for which the SDK decides to retry or stop |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. A local context cancellation or deadline, such as an SDK connect or operation timeout, counts only as a `retry` when the SDK replaces the stream, with status `Canceled` or `DeadlineExceeded` and type `transport_error`. If an identifiable server failure occurs alongside local cancellation, the counter records the server status and the SDK's decision. A server-returned `Canceled` or `DeadlineExceeded` can count as either decision. Caller shutdown is excluded.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Use stable logical reader names and a bounded set of topics and consumers to limit the number of exported series. The driver bounds its cache of counter bindings. The registry manages the exported series independently.

`metrics.WithTraces` checks the current detail mask for each topic event. Updating the mask takes effect for active readers and listeners. For pull readers, `trace.TopicReaderMessageEvents` enables messages and bytes. For listeners, `trace.TopicListenerStreamEvents` enables all four counters.

The SDK uses `metrics.RegistryWithDescriptors` on the scoped topic reader registry when available, then falls back to the registry passed to `metrics.WithTraces`. Descriptor registries receive the names and units above. When a reader has no consumer, the attribute is omitted. Legacy registries build names through `WithSystem` using their own separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

Message and byte counters use one `Add(int64)` or `Add(float64)` call per positive update. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK records metrics synchronously while receiving data, delivering messages to the application, or handling a failed session. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` and exports session errors with legacy naming. Exporting the three volume counters and the canonical names and units requires the pending [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).

# Topic writer metrics

`StartWriter` and `StartTransactionalWriter` report four cumulative counters in single-writer mode. `topicoptions.WithWriteToManyPartitions` disables these counters in both ordinary and transactional mode.

Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Use `topicoptions.WithWriterName` to set the name in single-writer mode. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

| Counter | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.writer.sending.messages` | `{message}` | | Messages the writer accepted into its queue |
| `ydb.topic.writer.sending.bytes` | `By` | | Uncompressed payload bytes of accepted messages, excluding metadata and protocol overhead |
| `ydb.topic.writer.written.messages` | `{message}` | | Accepted messages acknowledged by the server, including skipped and transactional acknowledgements |
| `ydb.topic.writer.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Session failures for which the SDK decides to retry or stop |

Each message counts once when the writer accepts it, even if it is resent after a reconnect or the write times out waiting for an acknowledgement. Rejected writes are not counted. A transactional acknowledgement counts when the server accepts the message in the transaction, before the transaction commits.

Session errors use the labels and classification described above for listeners. The writer counts a retry when the backoff completes and the next connection attempt starts. If shutdown cancels the backoff, the writer skips that retry event. Session failures while draining the queue follow the same retry policy. Once the driver starts closing, the writer stops reporting session errors. A failure the writer produces locally, such as a request it cannot build, counts with the decision it causes.

Interceptors that use a separate gRPC channel or replace RPC results can limit what the SDK observes. An established unary call or a stream that has yet to read its headers or a response can return a canonical gRPC deadline without exposing the context that timed out. An interceptor can also copy a status shared by several delegated calls, hiding which call returned it. The counter then uses the returned transport status. If the initial send returns `EOF` before gRPC exposes a final status or several delegated streams return indistinguishable `EOF` errors, the counter can record the transport code `Unknown`.

Writer trace hooks run synchronously in the writer's queueing and session processing paths. An acknowledgement can release a waiting `Write`, `Flush`, or `Close` before the corresponding `written.messages` update. To request shutdown from `OnWriterWrittenMessages`, signal the goroutine that owns the writer and return.

`metrics.WithTraces` checks the current topic writer detail mask for each writer event. Updating the mask takes effect for active writers. `trace.TopicWriterStreamEvents` enables the sending and written counters, and `trace.TopicWriterStreamLifeCycleEvents` enables session errors. Writers use the scoped topic writer registry for descriptors when available, then fall back to the registry passed to `metrics.WithTraces`. Writers use the same binding cache limit and `Add`/`Inc` contract as readers. Legacy registries receive `writer_name` and `error_type`. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods such as `Close`.
