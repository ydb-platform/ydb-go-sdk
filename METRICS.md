# Topic reader and listener metrics

Pull readers and listeners report five cumulative counters and two gauges. Listeners also report session errors. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Instrument | Kind | Unit | Additional labels | What it measures |
| --- | --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | Counter | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | Counter | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | `retry_decision`, `status_code`, `error.type` | Listener session failures for which the SDK decides to retry or stop |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | `topic` | Offset spans accepted for non-transactional commits |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | `topic` | Queued offset spans acknowledged by the server |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | | Messages buffered for delivery across the reader's topics |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | | Bytes requested successfully minus bytes received |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. A local context cancellation or deadline, such as an SDK connect or operation timeout, counts only as a `retry` when the SDK replaces the stream, with status `Canceled` or `DeadlineExceeded` and type `transport_error`. If an identifiable server failure occurs alongside local cancellation, the counter records the server status and the SDK's decision. A server-returned `Canceled` or `DeadlineExceeded` can count as either decision. Caller shutdown is excluded.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Use stable logical reader names and a bounded set of topics and consumers to limit the number of exported series. The driver bounds its cache of counter bindings. The registry manages the exported series independently.

`commit.queued` adds the length of each accepted range `[start, end)` whose end exceeds the partition session's committed offset. Gaps count toward the span, and duplicate or overlapping submissions count separately. A commit response or forced partition stop adds the full span of each pending range it newly covers to `commit.acknowledged`. Transactional commits can advance the committed offset while ordinary submissions await acknowledgement from the stream.

`local_buffer.messages` decreases when messages leave the buffer through delivery or discard. `credit_balance_bytes` subtracts the server-reported size of each read response and can be negative. Both gauges apply signed deltas. Closing a stream removes its outstanding contribution, including on reconnect.

`metrics.WithTraces` checks the current detail mask for each topic event. For pull readers, `trace.TopicReaderMessageEvents` enables message counts, received bytes and both gauges. `trace.TopicReaderStreamEvents` enables the commit counters. For listeners, `trace.TopicListenerStreamEvents` enables all eight instruments. After a mask change, each gauge reconciles its contribution on its next update or when the stream closes. Acknowledgement tracking requires a counter that supports batched updates. It retains only submissions admitted while the commit events are enabled.

Descriptor support is independent for counters (`metrics.RegistryWithDescriptors`) and gauges (`metrics.RegistryWithGaugeDescriptors`). For each capability, the SDK tries the scoped topic reader registry and then the registry passed to `metrics.WithTraces`. Descriptor registries receive the names and units above. They omit the `consumer` attribute for readers without a consumer. Legacy registries build names through `WithSystem` using their own separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

Message, byte and commit counters use one `Add(int64)` or `Add(float64)` call per positive update. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK records metrics synchronously on the reader and listener paths. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` on counters and uses legacy naming. The pending adapter change adds bulk counters and canonical names and units. [OpenTelemetry adapter PR](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37)

# Topic writer metrics

`StartWriter` and `StartTransactionalWriter` report three cumulative counters for single writers using the topic proxy. Enabling direct writes with `topicoptions.WithWriterDirectWrite(true)` or multiwriter mode with `topicoptions.WithWriteToManyPartitions` disables all three counters, including for transactional writers.

- `ydb.topic.writer.sending.messages` (`{message}`) counts messages accepted into the writer queue.
- `ydb.topic.writer.sending.bytes` (`By`) counts the uncompressed payload bytes of those messages, excluding metadata and protocol overhead.
- `ydb.topic.writer.written.messages` (`{message}`) counts queued messages matched to server acknowledgements, including skipped and transactional acknowledgements.

Queue admission counts once even if the SDK resends a message after reconnecting or the caller times out waiting for an acknowledgement. Rejected messages do not count. A transactional acknowledgement counts before commit. Rolling the transaction back leaves the counter unchanged.

Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Use `topicoptions.WithWriterName` to set a stable name. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

`trace.TopicWriterStreamEvents` enables all three counters. `metrics.WithTraces` checks the current detail mask for each event, including for active writers. The SDK looks for `metrics.RegistryWithDescriptors` on the scoped writer registry first, then on the registry passed to `metrics.WithTraces`. Legacy registries receive `writer_name`. The binding cache has the same limit as for readers. Counters must implement `Add(int64)` or `Add(float64)`.

Writer trace hooks run synchronously. An acknowledgement can release a waiting `Write`, `Flush`, or `Close` before the corresponding `written.messages` update. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods. To request shutdown from a hook, signal the goroutine that owns the writer and return.
