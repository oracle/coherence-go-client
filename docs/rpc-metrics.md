# Opt-in client RPC metrics

`RPCMetrics` measures gRPC calls through the [session interceptor hooks](session-interceptors.md).
Nothing is enabled by default. Construct one collector, install its two hooks,
and keep the normal address and TLS options for your deployment:

```go
metrics := coherence.NewRPCMetrics()
session, err := coherence.NewSession(ctx,
    coherence.WithAddress("localhost:1408"),
    coherence.WithUnaryInterceptors(metrics.UnaryClientInterceptor()),
    coherence.WithStreamInterceptors(metrics.StreamClientInterceptor()))
if err != nil {
    return err
}
defer session.Close()

for _, row := range metrics.Snapshot() {
    log.Printf("%s %s started=%d active=%d", row.Method, row.Type, row.Started, row.Active)
    for _, outcome := range row.Outcomes {
        log.Printf("  %s completed=%d duration_seconds=%g",
            outcome.Code, outcome.Completed, outcome.DurationSeconds)
    }
}
```

The [compilable example](../coherence/rpc_metrics_example_test.go) includes a cache
request. Your application owns collection intervals, registry/exporter selection
and any metrics endpoint. The client starts no metrics server or background polling.
Use a separate collector per session if needed, or share one to aggregate across
sessions without adding an address label.

## Measurements and bounds

Each observed method/type has a started count, an active count, and completion
counts and total durations by canonical gRPC status code. Durations use seconds
and are summed only after completion. These are cumulative counters with no reset
or histogram. A snapshot is coherent and detached; mutating or exporting its
records does not change the collector. Collectors and snapshots can be used
concurrently. Do not copy a collector after first use.

Method labels are restricted to the 29 generated v0 cache methods, the v1
`/coherence.proxy.v1.ProxyService/subChannel` method, and one `unknown` bucket.
Types are `unary`, `client_stream`, `server_stream` and `bidi_stream`. Noncanonical
status codes map to `Unknown`. Thus there are at most 124 method/type records,
each with at most 17 completion outcomes. Only observed records are returned.
Keys, values, cache names, addresses, credentials, arbitrary metadata, request
payloads and error text never become labels or retained metric data.

| Situation | Measurement |
| --- | --- |
| Unary call | One start and one completion after the remaining interceptor chain returns. |
| Streaming call | One start at creation; one completion when gRPC terminates the RPC, including failed creation. Duration is its lifetime. |
| Successful server-stream EOF | `OK` once, after consuming the terminal status. |
| Cancellation/deadline without another receive | gRPC's terminal callback completes the metric. |
| Successful `CloseSend` | Half-close only; the RPC can still receive replies. |
| Transport `SendMsg` EOF | The final receive status determines completion; EOF from sending is not success. |
| Recovery | The old RPC terminates; its replacement starts a new RPC. |

Stream callbacks use the status chosen by gRPC. In concurrent cancellation and
completion, the collector does not invent a different status or later overwrite
the recorded outcome. Reading messages, cancelling the call or closing the
connection remains the application's responsibility; instrumentation does not
drain streams or keep abandoned calls alive.

Install metrics first if refusals from later application interceptors should be
counted. An earlier interceptor can refuse without invoking the collector.
Other stream interceptors must forward call options to gRPC. Existing caller
completion callbacks, contexts, arguments, replies and returned errors are
preserved. The collector does not wrap the stream or invoke its methods.

## RPCs, operations and retries

A v1 subchannel carries many Coherence requests. Cache, queue and topic services
use the same gRPC method name and are deliberately aggregated without examining
their initialization payloads. An error envelope for one request does not finish
the stream or increment an RPC failure. A successful Coherence `Complete` also
does not finish a shared RPC. Therefore these counters are not cache-operation
counts, per-operation latency or per-operation success rates.

Dedicated v1 subchannels can be cancelled after their Coherence operation
succeeds. That RPC legitimately records `Canceled`. Normal session closure can
also record cancellation. Initial v1 negotiation against a v0-only server records
an unsuccessful v1 probe before v0 fallback. Interpret these as transport
lifecycle observations, not application failures.

One interceptor invocation can contain multiple underlying gRPC attempts, including
transparent retries. Duration spans those attempts; they do not increment the
collector's started count separately. The collector neither disables nor adds
retries, reconnects or mutation replay. It does not call `ClientStream.Context`,
which can commit the current gRPC attempt and disable retries.

Near-cache statistics measure local hits, misses and retained entries. Server and
proxy metrics measure their own resources and work. None of those measurements
can be derived from these client RPC counters.

## Integration choice

This implementation uses the already-pinned gRPC dependency's
[`OnFinish`](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#OnFinish) callback
internally. That API is marked **experimental**; dependency upgrades must retain
the terminal/cancellation regression tests. gRPC's own
[OpenTelemetry client metrics](https://github.com/grpc/grpc-go/blob/v1.86.0/stats/opentelemetry/client_metrics.go)
uses the same callback. No new exporter dependency is required.

Applications can instead install their chosen standard middleware through the
session hooks. In the evaluated
[Prometheus provider v1.1.1](https://github.com/grpc-ecosystem/go-grpc-middleware/blob/providers/prometheus/v1.1.1/providers/prometheus/go.mod),
the default middleware dependency is v2.1.0. Its
[client stream implementation](https://github.com/grpc-ecosystem/go-grpc-middleware/blob/v2.1.0/interceptors/client.go),
and the separately evaluated
[v2.3.4 implementation](https://github.com/grpc-ecosystem/go-grpc-middleware/blob/v2.3.4/interceptors/client.go),
report from receive paths without once-only/cancellation protection. The newer
[upstream correction](https://github.com/grpc-ecosystem/go-grpc-middleware/commit/4e0a40b3d8475d2d0edcb25751c52175fd9f882d)
must not be assumed to exist in those releases. We therefore did not introduce
that dependency to satisfy this collector's cancellation and single-completion
contract. Reassess actual resolved versions when selecting application middleware.

Current [`otelgrpc`](https://pkg.go.dev/go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc)
uses a client stats handler, which is a different extension point from these
interceptor hooks. Standard gRPC telemetry also distinguishes
[per-call and per-attempt metrics](https://grpc.io/docs/guides/opentelemetry-metrics/).
This collector exposes only the bounded per-call measurements described above.
