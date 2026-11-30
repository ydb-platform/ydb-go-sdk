# Topic partition-session gauge

Topic readers and listeners expose the `ydb.topic.reader.partition_session.count`
observable gauge in `{session}` units.

```go
adapter := telemetryotel.Meter(otelMeter)
db, err := ydb.Open(ctx, connectionString, ydb.WithMeter(adapter))
if err != nil {
    return err
}
defer db.Close(ctx)

reader, err := db.Topic().StartReader(
    "consumer",
    topicoptions.ReadTopic("topic"),
    topicoptions.WithReaderName("ingestion"),
)
if err != nil {
    return err
}
defer reader.Close(ctx)
```

The application owns the provider, collection and export.
Different resources can observe the same attribute set, and the backend must
sum their observations within one collection. Pass the same
[OpenTelemetry adapter](../examples/telemetryotel/README.md) to every driver
whose observations must be summed, even when they use the same OpenTelemetry meter.

| Attribute | Value |
| --- | --- |
| `reader.name` | Resource name (`default` when empty). Listeners use `topicoptions.WithListenerReaderName`. |
| `topic` | Absolute normalized path of the selected topic. |
| `consumer` | Consumer name. Omitted for consumerless reads. |
| `endpoint` | Configured endpoint authority. |
| `database` | Normalized database path. |

The gauge counts SDK-owned sessions from admission until the SDK closes or
removes them locally or their stream is retired. On a graceful stop, a pull
reader closes the session before sending the stop response; a listener waits
for the handler to confirm and flushes pending commits before closing the
session and queuing the response. Forced stops retire sessions immediately.
Selected topics with no active sessions report zero until the resource closes.

Close readers and listeners before closing their driver. Close disables new
observations and schedules unregister without waiting for the backend, so it
can run during or from inside a collection. An in-flight callback may finish.
