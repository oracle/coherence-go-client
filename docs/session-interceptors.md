# Session gRPC interceptors

Use `WithUnaryInterceptors` and `WithStreamInterceptors` to add standard gRPC
client interceptors to one session.

For bounded call counts, terminal statuses and durations, see the optional
[RPC metrics collector](rpc-metrics.md).

For example, these hooks log RPC timing and stream creation without changing
request or error handling:

```go
unary := func(ctx context.Context, method string, req, reply any,
    cc *grpc.ClientConn, next grpc.UnaryInvoker, options ...grpc.CallOption) error {
    start := time.Now()
    err := next(ctx, method, req, reply, cc, options...)
    log.Printf("unary %s took %s", method, time.Since(start))
    return err
}
stream := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
    method string, next grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
    result, err := next(ctx, desc, cc, method, options...)
    log.Printf("stream creation %s", method)
    return result, err
}
session, err := coherence.NewSession(ctx,
    coherence.WithAddress("localhost:1408"),
    coherence.WithUnaryInterceptors(unary),
    coherence.WithStreamInterceptors(stream))
if err != nil {
    return err
}
defer session.Close()
```

This example uses `context`, `log`, `time`, `google.golang.org/grpc` and
`github.com/oracle/coherence-go-client/v2/coherence`. Keep the usual session TLS
options for your deployment. Adding hooks does not change transport credentials,
connection readiness, protocol negotiation, timeouts or retry policy.

Repeated options append their hooks in order; the first hook is outermost.
For example, `WithUnaryInterceptors(a, b), WithUnaryInterceptors(c)` produces
`a → b → c → RPC → c → b → a`. Empty lists add nothing. A nil hook is an error
before any connection is opened. Each option immediately copies its input list,
session construction copies the configured lists, and `GetOptions` returns copies.
The lists are private; `SessionOptions` remains comparable. Configure interceptors
through these options rather than assigning fields.
Changing these slices later does not reconfigure a session. Function values and
captured application state remain shared, so protect mutable state used by
concurrent calls, streams or sessions that reuse an option.

## What a hook observes

v0 cache operations include unary RPCs and operation streams such as `GetAll`.
Those operation hooks receive the call context, including outgoing metadata.
v0 listener streams are long lived and use their own lifecycle context.

v1 cache, queue and topic operations use multiplexed service streams. A stream
hook runs when the underlying gRPC stream is created, including replacement
streams after recovery and dedicated subchannels used by operations such as
continuous aggregation. Several cache calls can share a single stream-creation
callback. A successful creation callback is not a Coherence handshake result,
an operation acknowledgement or a measure of the stream's lifetime.

v1 subchannels use their own contexts. Individual operation values and metadata
are not copied into them, even for a call that opens a dedicated subchannel.
Session initialization still observes its cancellation/deadline while establishing
the stream, but cancelling that initial context afterward does not cancel the
established stream. An interceptor can attach metadata to a stream when it is
created; that metadata applies to the entire stream, not to each multiplexed call.
Use only stream-wide information there.

To observe messages, wrap `grpc.ClientStream` and delegate its methods, preserving
errors, cancellation and gRPC's concurrent send/receive rules. Message callbacks
are transport observations, not one callback per public cache operation. Do not
retry an invocation or recreate a stream inside an observational hook: mutations
may already have taken effect. Return errors unchanged unless intentionally
implementing application policy.
