# Topic reader and listener metrics

Pull readers and listeners share four cumulative counters. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Counter | Unit | Additional labels | What it counts |
| --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Session failures for which the SDK decides to retry or stop |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`. Local context cancellations and deadlines, including SDK connect and operation timeouts, are not session failures and are not counted; `Canceled` and `DeadlineExceeded` statuses returned by the server are.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Each distinct `topic` and `reader.name` value produces its own series. Use a small set of stable logical reader names and read a bounded set of topics.

`metrics.WithTraces` reads the topic detail mask once when the option is created. Topic reader metrics go to one registry: if a driver gets several `metrics.WithTraces` options, the last one wins. For pull readers, `trace.TopicReaderMessageEvents` enables messages and bytes and `trace.TopicReaderStreamEvents` enables session errors. For listeners, `trace.TopicListenerStreamEvents` enables all four counters.

Registries implementing `metrics.RegistryWithDescriptors` receive the names and units above. When a reader has no consumer, the attribute is omitted. Legacy registries build names through `WithSystem` using their own separator and receive `reader_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

Message and byte counters use one `Add(int64)` or `Add(float64)` call per positive update. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK records metrics synchronously while receiving data, delivering messages to the application, or handling a failed session. Custom registry methods must return promptly without panicking or calling driver, reader, or listener lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` and exports session errors with legacy naming. Exporting the three volume counters and the canonical names and units requires the pending [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).
