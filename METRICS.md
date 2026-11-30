# Topic reader and listener metrics

Pull readers and listeners share six cumulative counters and two gauges. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Instrument | Kind | Unit | Additional labels | What it measures |
| --- | --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | Counter | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | Counter | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | `retry_decision`, `status_code`, `error.type` | Session failures for which the SDK decides to retry or stop |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | `topic` | Offset spans accepted for non-transactional commits |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | `topic` | Queued offset spans acknowledged by the server |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | | Messages buffered for delivery across the reader's topics |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | | Bytes requested successfully minus bytes received |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Each distinct `topic` and `reader.name` value produces its own series. Use a small set of stable logical reader names and read a bounded set of topics.

`commit.queued` adds `end - start` for each accepted range `[start, end)` whose end exceeds the partition session's committed offset. Gaps count toward the span, and duplicate or overlapping submissions count separately. A server acknowledgement adds the full span of each pending range it newly covers to `commit.acknowledged`. Transactional commits can advance the committed offset while ordinary submissions await acknowledgement from the stream.

`local_buffer.messages` decreases when messages leave the buffer through delivery or discard. `credit_balance_bytes` subtracts the server-reported size of each read response and can be negative. Both gauges apply signed deltas. Closing a stream removes its outstanding contribution, including on reconnect.

`metrics.WithTraces` reads the topic detail mask once when the option is created. For pull readers, `trace.TopicReaderMessageEvents` enables received and delivered messages, received bytes, and both gauges. `trace.TopicReaderStreamEvents` enables the commit counters and session errors. For listeners, `trace.TopicListenerStreamEvents` enables all eight instruments.

Registries can implement `metrics.RegistryWithDescriptors` for counters and `metrics.RegistryWithGaugeDescriptors` for gauges independently. Each capability supplies the corresponding instruments with the names and units above and omits the `consumer` attribute for readers without a consumer. The legacy registration methods build names through `WithSystem` using the registry's separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

Message, byte, and commit counters use one `Add(int64)` call per positive update, falling back to `Add(float64)` when available. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK tracks pending commit spans only for topics whose acknowledgement counter supports batched updates. The SDK records metrics synchronously on the reader and listener paths. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` on counters and uses legacy naming. Support for the five bulk counters and the canonical instrument names and units is included in the [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).
