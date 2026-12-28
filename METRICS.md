# Topic reader and listener metrics

Pull readers and listeners report three cumulative counters for message counts and received bytes. Listeners also report session errors. Both report two duration histograms for compressed messages. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Counter | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Listener session failures for which the SDK decides to retry or stop |

| Histogram | Recommended unit | Additional labels | What it measures |
| --- | --- | --- | --- |
| `ydb.topic.reader.message.processing.duration` | `s` | `topic`, `codec`, `outcome`, `error_type` | Per-message SDK conversion plus active decoder initialization and reads |
| `ydb.topic.reader.compression.duration` | `s` | `topic`, `codec`, `outcome`, `error_type` | Active decoder initialization and reads |

Each compressed message records one sample per histogram when reading reaches EOF or the first error, including decoder initialization failures. Time buffered, waiting for the application, inside application handlers, or paused between reads is excluded. RAW messages and partial reads that never reach EOF or an error produce no samples.

`codec` is `gzip`, `lzop`, `zstd`, or `unknown`. Successful reads use `outcome=ok` and an empty `error_type`. Failed reads use `outcome=error` and `error_type=decode_error`.

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. A local context cancellation or deadline, such as an SDK connect or operation timeout, counts only as a `retry` when the SDK replaces the stream, with status `Canceled` or `DeadlineExceeded` and type `transport_error`. If an identifiable server failure occurs alongside local cancellation, the counter records the server status and the SDK's decision. A server-returned `Canceled` or `DeadlineExceeded` can count as either decision. Caller shutdown is excluded.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Use stable logical reader names and a bounded set of topics and consumers to limit the number of exported series. The driver bounds its cache of counter and timer bindings. The registry manages the exported series independently.

`metrics.WithTraces` checks the current detail mask for each topic event, including once when a message read completes or fails. Updating the mask takes effect for active readers and listeners. For pull readers, `trace.TopicReaderMessageEvents` enables messages, bytes, and both histograms. For listeners, `trace.TopicListenerStreamEvents` enables all four counters and both histograms.

The SDK uses `metrics.RegistryWithDescriptors` on the scoped topic reader registry when available, then falls back to the registry passed to `metrics.WithTraces`. Descriptor registries receive the counter names and units above. When a reader has no consumer, the counter attribute is omitted. Legacy registries build names through `WithSystem` using their own separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

The duration histograms use `TimerVec` and pass `time.Duration` to `Timer.Record`. The registry determines the exported unit and conversion. Seconds are recommended. Timer names use the registry's separator. Timer labels use `reader_name` and `error_type` even when the registry supports counter descriptors. The `consumer` label is empty when no consumer is configured.

Message and byte counters use one `Add(int64)` or `Add(float64)` call per positive update. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK records metrics synchronously while receiving data, delivering messages to the application, or handling a failed session. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` and exports session errors with legacy naming. Exporting the three volume counters and the canonical names and units requires the pending [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).

# Topic writer metrics

`StartWriter` and `StartTransactionalWriter` report three cumulative counters for single writers using the topic proxy. Enabling direct writes with `topicoptions.WithWriterDirectWrite(true)` or multiwriter mode with `topicoptions.WithWriteToManyPartitions` disables all three counters, including for transactional writers.

- `ydb.topic.writer.sending.messages` (`{message}`) counts messages accepted into the writer queue.
- `ydb.topic.writer.sending.bytes` (`By`) counts the uncompressed payload bytes of those messages, excluding metadata and protocol overhead.
- `ydb.topic.writer.written.messages` (`{message}`) counts queued messages matched to server acknowledgements, including skipped and transactional acknowledgements.

Queue admission counts once even if the SDK resends a message after reconnecting or the caller times out waiting for an acknowledgement. Rejected messages do not count. A transactional acknowledgement counts before commit. Rolling the transaction back leaves the counter unchanged.

Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Use `topicoptions.WithWriterName` to set a stable name. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

`trace.TopicWriterStreamEvents` enables all three counters. `metrics.WithTraces` checks the current detail mask for each event, including for active writers. The SDK looks for `metrics.RegistryWithDescriptors` on the scoped writer registry first, then on the registry passed to `metrics.WithTraces`. Legacy registries receive `writer_name`. The binding cache has the same limit as for readers. Counters must implement `Add(int64)` or `Add(float64)`.

Writer trace hooks run synchronously. An acknowledgement can release a waiting `Write`, `Flush`, or `Close` before the corresponding `written.messages` update. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods. To request shutdown from a hook, signal the goroutine that owns the writer and return.
