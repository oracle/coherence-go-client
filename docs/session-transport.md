# Choosing a session transport

`coherence.NewSession(ctx, ...)` defaults to gRPC and JSON. To select gRPC
explicitly, add `coherence.WithTransport(coherence.TransportGRPC)`. Existing
gRPC v1/v0 negotiation, TLS, discovery and serializer options still apply.
A second selection, even of the same transport, is an error.

The experimental Extend adapter in this source tree supports a dedicated
loopback TCP proxy running POF. Use a separate session for each provider.
An unavailable endpoint or an unsupported operation never switches providers.

## Connect to an Extend proxy

Use the TCP port of a POF Extend proxy listening on loopback. The example
uses port 18845. Configure the server with the same serializer and key
schema. The [Java interoperability fixture](../coherence/internal/extend/README.md)
uses a private port and stock Coherence CE 26.10.

```go
import (
    "context"

    "github.com/oracle/coherence-go-client/v2/coherence"
)

func lookupCount(ctx context.Context, key string) (*int32, bool, error) {
    session, err := coherence.NewSession(ctx,
        coherence.WithTransport(coherence.TransportExtend),
        coherence.WithAddress("127.0.0.1:18845"),
        coherence.WithPlainText(),
        coherence.WithFormat("pof"),
    )
    if err != nil {
        return nil, false, err
    }
    defer session.Close()

    counts, err := coherence.GetNamedCache[string, int32](session, "counts")
    if err != nil {
        return nil, false, err
    }
    return counts.Lookup(ctx, key)
}
```

In an application, reuse the session and cache across calls. Extend requires
all four options shown above. It accepts a numeric loopback address with
a nonzero port and ignores the gRPC address environment variable. Use
`WithPOFRegistry` to register user types before opening the session. The
session takes a snapshot of those registrations. Use ordinary lossless
POF keys without custom key association or partition routing.

`WithRequestTimeout` supplies the default deadline. Extend also limits each
wire exchange to ten seconds, uses a 16 MiB frame limit and serializes
requests across the connection. TLS settings, gRPC interceptors, nonempty
scope, POF messaging, JSON number options, verified v1 expiry and nonzero
ready or disconnect timeouts are rejected. Discovery, authentication,
redirect and reconnect remain outside this loopback profile.

## Check capabilities

`session.GetTransport()` identifies the selected adapter.
`session.Capabilities()` returns a value snapshot of protocol versions and
client operations. An open Extend session has negotiated Messaging 3,
CacheService 1 and NamedCache 10. A gRPC session reports its ordinary
cache protocol version and leaves the Extend-specific versions zero.
These numbers belong to different protocols. They cannot establish
storage-owner eligibility or deployment-specific fixes. The gRPC diagnostic
`GetCacheServiceInfo` returns `ErrUnsupportedOperation` on Extend and
`GetProtocolVersion` returns -1 there. Closed sessions advertise no operations.

| Operation | Extend session |
| --- | --- |
| `GetNamedMap`, `GetNamedCache` | One shared handle per exact nonblank name and key/value type pair. A conflicting type fails until release. |
| `Get`, `Lookup`, `GetOrDefault`, `ContainsKey` | One singleton GetAll request. Only absence selects the default. |
| `Put`, `PutWithExpiry` with zero expiry, `Remove` | Return the previous value from the same request. |
| `Release` | Retires every alias and emits a local release event. Reacquisition leaves stored data intact. A stale release cannot retire a replacement. |
| `Close` | Closes this session only. Other sessions keep their own handles and connections. |
| Other remote operations | Unsupported, including size and readiness checks, nonzero expiry, bulk calls, queries, processors, indexes, aggregates, map event subscriptions, near caches, destroy, queues and topics. |

For a typed value, `Lookup` returns `nil, false, nil` for absence,
`nil, true, nil` for mapped null, and a non-nil pointer for zero.
`pof.RawValue` retains the explicit null frame. Use `Lookup` when presence
matters. Unsupported operations report `coherence.ErrUnsupportedOperation`
through the method error or result stream. Lifecycle listeners can observe
local release. Remote lifecycle notifications are outside this profile.

The legacy method `cache.InvokeAll` on session-created handles now
returns a stream error on both providers. On gRPC use the typed package
functions `coherence.InvokeAll`, `coherence.InvokeAllKeys` or
`coherence.InvokeAllFilter`. They preserve the explicit result type and
selection. Extend does not support entry processors in this profile.

A failed exchange retires the connection. A cancellation before dispatch
does not send a mutation. If `errors.Is(err, coherence.ErrUncertainMutation)`
is true, some write bytes were sent and confirmation was lost. This includes
cancellation or timeout after dispatch. Reconcile state through a new
session before deciding what to do. Go never replays an uncertain mutation.
