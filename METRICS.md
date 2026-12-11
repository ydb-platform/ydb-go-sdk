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

Writers and multiwriters share four cumulative counters. Each series carries the configured `endpoint`, normalized `database` and `topic` paths, and `writer.name`. A relative topic path resolves against the database. Set the name with `topicoptions.WithWriterName`. An empty or omitted name becomes `default`. Writers with identical labels contribute to the same series.

| Counter | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.writer.sending.messages` | `{message}` | | Messages the writer accepted into its queue |
| `ydb.topic.writer.sending.bytes` | `By` | | Uncompressed payload bytes of accepted messages, excluding metadata and protocol overhead |
| `ydb.topic.writer.written.messages` | `{message}` | | Accepted messages acknowledged by the server, including skipped and transactional acknowledgements |
| `ydb.topic.writer.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Session failures for which the SDK decides to retry or stop |

Each message counts once when the writer accepts it, even if it is resent after a reconnect or the write times out waiting for an acknowledgement. Rejected writes are not counted. A transactional acknowledgement counts when the server accepts the message in the transaction, before the transaction commits. A multiwriter counts accepted and acknowledged messages once for the logical writer, including messages that a partition split confirms. Its partition writers report their own session failures with the multiwriter's labels.

Session errors use the labels and classification described above for listeners. A retry is counted when the backoff completes and the writer opens a replacement stream. Closing the writer during the backoff records nothing. A failure the writer produces locally, such as a request it cannot build, counts with the decision it causes.

Writers also report four duration histograms through `Timer` vectors. Their names are built through `WithSystem`, and they carry `endpoint`, `database`, `topic` and `writer_name`. Processing and compression samples add `codec`, `outcome` and `error_type`.

| Histogram | Additional labels | What it measures |
| --- | --- | --- |
| `ydb.topic.writer.buffer.wait.duration` | | Time a write waited for queue capacity before the writer accepted it |
| `ydb.topic.writer.message.processing.duration` | `codec`, `outcome`, `error_type` | Time to prepare one message for a compressing codec |
| `ydb.topic.writer.compression.duration` | `codec`, `outcome`, `error_type` | Time of one compressor run |
| `ydb.topic.writer.message.ack.duration` | | Time from the first send of one message until the writer handles its acknowledgement |

`buffer.wait.duration` records one sample for a write that waited for capacity and was then accepted: per `Write` call for a writer and per message for a multiwriter. A write that found room records nothing, and so do cancelled waits, writes rejected after the wait and writers configured to fail on a full queue.

Processing starts when the message reserves queue capacity. With a fixed codec a writer finishes it when the message is accepted. With automatic codec selection, and in a multiwriter, it finishes when the SDK builds the first request that contains the message. A write rejected after it reserved capacity records `outcome=error` with `error_type=preparation_error`. Compression covers one compressor run over the messages of a write or a request, including the trial runs of automatic codec selection; sending bytes that are already compressed records nothing. A failed run records `outcome=error` with `error_type=encode_error`. Successful samples have `outcome=ok` and an empty `error_type`. `codec` is `gzip`, `lzop`, `zstd`, or `unknown` for other codecs. Messages with the RAW codec record neither processing nor compression samples.

Acknowledgement timing starts at the first send of the message and is not reset by resends after a reconnect. A multiwriter finishes it when the logical writer confirms the acknowledgement, including a confirmation by a partition split. Messages acknowledged without having been sent by this writer record nothing.

`metrics.WithTraces` checks the current topic writer detail mask for each writer event. Updating the mask takes effect for active writers. `trace.TopicWriterStreamEvents` enables the sending and written counters and the four histograms, and `trace.TopicWriterStreamLifeCycleEvents` enables session errors. Writers use the same registry selection, binding cache bound and `Add`/`Inc` contract as readers. Legacy registries receive `writer_name` and `error_type`. Custom registry methods must return promptly without panicking or calling driver or writer lifecycle methods such as `Close`.
