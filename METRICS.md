# Topic reader and listener metrics

Pull readers and listeners report three cumulative counters for message counts and received bytes. Listeners also report session errors. Both kinds report two commit counters and two gauges. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Instrument | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Listener session failures for which the SDK decides to retry or stop |
| `ydb.topic.reader.commit.queued` | `{message}` | `topic` | Offset spans of the commit ranges the SDK accepts for sending |
| `ydb.topic.reader.commit.acknowledged` | `{message}` | `topic` | Offset spans of queued commit ranges the server acknowledged |
| `ydb.topic.reader.local_buffer.messages` | `{message}` | | Gauge: messages received and not yet handed to the application |
| `ydb.topic.reader.credit_balance_bytes` | `By` | | Gauge: read credit requested from the server and not yet used by read responses |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. A local context cancellation or deadline, such as an SDK connect or operation timeout, counts only as a `retry` when the SDK replaces the stream, with status `Canceled` or `DeadlineExceeded` and type `transport_error`. If an identifiable server failure occurs alongside local cancellation, the counter records the server status and the SDK's decision. A server-returned `Canceled` or `DeadlineExceeded` can count as either decision. Caller shutdown is excluded.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

A commit range counts its half-open offset span, including gaps between messages, once when the SDK accepts it for sending. Duplicate submissions count separately. Ranges ending at or below the committed offset at that moment, commits made through a transaction, and commits accepted after their stream stopped receiving acknowledgements are not counted. A server acknowledgement counts the full span of every queued range it newly covers, regardless of the order in which the ranges were queued, so repeated and stale acknowledgements add nothing. When the server stops a partition session without a graceful stop, the queued ranges its final committed offset covers count as acknowledged. Pending ranges are tracked per partition session only while the commit counters are enabled.

The gauges change by signed amounts. `local_buffer.messages` rises when a batch enters the pull reader queue or a listener partition queue, and falls when the batch is handed to the application or dropped. `credit_balance_bytes` rises by the size of each read request the SDK sends and falls by the size each read response reports. When a stream closes or fails, its remaining balance is removed, so both gauges return to zero once no stream is open. The SDK applies changes from different goroutines in any order, so a sample taken between two of them can briefly show a negative value.

Use stable logical reader names and a bounded set of topics and consumers to limit the number of exported series. The driver bounds its cache of counter bindings. The registry manages the exported series independently.

`metrics.WithTraces` checks the current detail mask for each topic event. Updating the mask takes effect for active readers and listeners. For pull readers, `trace.TopicReaderMessageEvents` enables messages and bytes, and `trace.TopicReaderStreamEvents` enables both commit counters. For listeners, `trace.TopicListenerStreamEvents` enables all six counters. The gauges apply every change regardless of the mask, because a change skipped while the mask is off could never be compensated later. With `metrics.WithTraces` configured, pull readers and listeners track their pending commit ranges and report balance changes even while the mask disables the counters.

The SDK uses `metrics.RegistryWithDescriptors` on the scoped topic reader registry when available, then falls back to the registry passed to `metrics.WithTraces`. Descriptor registries receive the names and units above. When a reader has no consumer, the attribute is omitted. Legacy registries build names through `WithSystem` using their own separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer. When the counters use descriptors, the gauges use `metrics.RegistryWithGaugeDescriptors` found the same way; otherwise the gauges are created through `GaugeVec` and receive the same labels as the counters.

Message, byte and commit counters use one `Add(int64)` or `Add(float64)` call per positive update. Gauges use one `Add(float64)` call per non-zero change. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK records metrics synchronously while requesting or receiving data, queuing or acknowledging commits, delivering messages to the application, closing a stream, or handling a failed session. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` and exports session errors with legacy naming. Exporting the volume and commit counters, and the canonical names and units, requires the pending [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).

# Topic writer metrics

`StartWriter` and `StartTransactionalWriter` report three cumulative counters for single writers using the topic proxy. Enabling direct writes with `topicoptions.WithWriterDirectWrite(true)` or multiwriter mode with `topicoptions.WithWriteToManyPartitions` disables all three counters, including for transactional writers.

- `ydb.topic.writer.sending.messages` (`{message}`) counts messages accepted into the writer queue.
- `ydb.topic.writer.sending.bytes` (`By`) counts the uncompressed payload bytes of those messages, excluding metadata and protocol overhead.
- `ydb.topic.writer.written.messages` (`{message}`) counts queued messages matched to server acknowledgements, including skipped and transactional acknowledgements.

Queue admission counts once even if the SDK resends a message after reconnecting or the caller times out waiting for an acknowledgement. Rejected messages do not count. A transactional acknowledgement counts before commit. Rolling the transaction back leaves the counter unchanged.

Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Use `topicoptions.WithWriterName` to set a stable name. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

`trace.TopicWriterStreamEvents` enables all three counters. `metrics.WithTraces` checks the current detail mask for each event, including for active writers. The SDK looks for `metrics.RegistryWithDescriptors` on the scoped writer registry first, then on the registry passed to `metrics.WithTraces`. Legacy registries receive `writer_name`. The binding cache has the same limit as for readers. Counters must implement `Add(int64)` or `Add(float64)`.

Writer trace hooks run synchronously. An acknowledgement can release a waiting `Write`, `Flush`, or `Close` before the corresponding `written.messages` update. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods. To request shutdown from a hook, signal the goroutine that owns the writer and return.
