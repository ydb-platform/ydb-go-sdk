# Topic reader and listener metrics

Pull readers and listeners report three cumulative counters for message counts and received bytes, and a gauge of active partition sessions. Listeners also report session errors. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and the reader name. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Metric | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Listener session failures for which the SDK decides to retry or stop |
| `ydb.topic.reader.partition_session.count` | `{session}` | `topic` | Partition sessions that are currently active |

`partition_session.count` is a synchronous gauge updated on session events. It goes up by one when the server starts a partition session. It goes down by one when the session ends: on receipt of a forced stop, or on a graceful stop when the SDK closes the session locally before confirming the stop. Closing a stream removes its remaining reported sessions in one update per topic. If the caller cancels `Close`, reporting can finish later. A successful close waits for the remaining updates. If a start update is in progress when the session or stream closes, the SDK subtracts that session after its start update completes. During stream shutdown, this compensating decrement may be reported before the session context is canceled. A topic gets a series when its first session starts. After its last session ends, the series reads 0.

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. A local context cancellation or deadline, such as an SDK connect or operation timeout, counts only as a `retry` when the SDK replaces the stream, with status `Canceled` or `DeadlineExceeded` and type `transport_error`. If an identifiable server failure occurs alongside local cancellation, the counter records the server status and the SDK's decision. A server-returned `Canceled` or `DeadlineExceeded` can count as either decision. Caller shutdown is excluded.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Use stable logical reader names and a bounded set of topics and consumers to limit the number of exported series. The driver bounds its cache of counter bindings. The registry manages the exported series independently.

`metrics.WithTraces` checks the current detail mask for each topic event. Updating the mask takes effect for active readers and listeners. For pull readers, `trace.TopicReaderMessageEvents` enables messages and bytes. For listeners, `trace.TopicListenerStreamEvents` enables all four counters. The partition session gauge does not depend on the mask: it applies every change, so it stays balanced when the mask changes while sessions are open.

The SDK uses `metrics.RegistryWithDescriptors` on the scoped topic reader registry when available, then falls back to the registry passed to `metrics.WithTraces`. When the counters use descriptors, the SDK also looks for `metrics.RegistryWithGaugeDescriptors` on the scoped registry and then on the root registry. Instruments created with descriptors receive the names and units above, use `reader.name`, and omit `consumer` for a reader without a consumer. Legacy instruments build names through `WithSystem` using their registry's separator, use `reader_name`, and receive an empty `consumer` value in that case. A configuration with descriptor counters and a legacy gauge uses `reader.name` on the counters and `reader_name` on the gauge. Legacy session error counters use `error_type`.

Message and byte counters use one `Add(int64)` or `Add(float64)` call per positive update. Counters implementing only `Inc()` receive session-error updates, one per decision. The gauge receives one `Add` call with the change per session event. The SDK records metrics synchronously while receiving data, delivering messages to the application, handling a failed session, or starting and ending partition sessions. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 exports the partition session gauge with a legacy name and no unit via an up/down counter. Its counters support only `Inc()`, so it exports session errors. The pending [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37) adds volume counters and canonical names and units.

# Topic writer metrics

`StartWriter` and `StartTransactionalWriter` report three cumulative counters for single writers using the topic proxy. Enabling direct writes with `topicoptions.WithWriterDirectWrite(true)` or multiwriter mode with `topicoptions.WithWriteToManyPartitions` disables all three counters, including for transactional writers.

- `ydb.topic.writer.sending.messages` (`{message}`) counts messages accepted into the writer queue.
- `ydb.topic.writer.sending.bytes` (`By`) counts the uncompressed payload bytes of those messages, excluding metadata and protocol overhead.
- `ydb.topic.writer.written.messages` (`{message}`) counts queued messages matched to server acknowledgements, including skipped and transactional acknowledgements.

Queue admission counts once even if the SDK resends a message after reconnecting or the caller times out waiting for an acknowledgement. Rejected messages do not count. A transactional acknowledgement counts before commit. Rolling the transaction back leaves the counter unchanged.

Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Use `topicoptions.WithWriterName` to set a stable name. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

`trace.TopicWriterStreamEvents` enables all three counters. `metrics.WithTraces` checks the current detail mask for each event, including for active writers. The SDK looks for `metrics.RegistryWithDescriptors` on the scoped writer registry first, then on the registry passed to `metrics.WithTraces`. Legacy registries receive `writer_name`. The binding cache has the same limit as for readers. Counters must implement `Add(int64)` or `Add(float64)`.

Writer trace hooks run synchronously. An acknowledgement can release a waiting `Write`, `Flush`, or `Close` before the corresponding `written.messages` update. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods. To request shutdown from a hook, signal the goroutine that owns the writer and return.
