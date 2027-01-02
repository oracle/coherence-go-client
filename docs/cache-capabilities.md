# Checking cache operations against the serving deployment

A ready cache may have owners at different upgrade levels. Use
`session.Capabilities()` for the client and ordinary connection,
`cache.IsReady(ctx)` for storage readiness, and
`coherence.ProbeCacheCapabilities` for a fresh per-operation observation.

For example, a caller with a named cache can inspect the operations its
deployment needs.

```go
report, err := coherence.ProbeCacheCapabilities(ctx, cache,
    coherence.OperationOrderedPages,
    coherence.OperationBulkExpiry,
    coherence.OperationConditionalExpiry,
    coherence.OperationContinuousAggregation)
if err != nil {
    return err
}
for _, r := range report {
    fmt.Printf("op %d, client %t, protocol %t, local policy %t, owners %v\n",
        r.Operation, r.ClientSupported, r.ProtocolSupported,
        r.DeploymentAllowed, r.Effective)
}
```

Request 1 to 32 distinct nonzero operation IDs. The result follows the
request order. An invalid reply, cancellation or connection failure returns
an error and no partial report. A report contains no guard and never
authorizes a later operation.

| Field | Meaning |
| --- | --- |
| `ClientSupported` | The selected provider implements the operation. Specific filters, aggregators and value types have additional restrictions. |
| `ProtocolSupported` | The observed protocol can carry the original operation. This does not establish an owner capability. |
| `DeploymentAllowed` | Local client policy permits this operation, including the independent checks for verified expiry. A guarded operation still needs CacheService 4 and fresh positive evidence. |
| `Effective` | Evidence from the serving proxy and the required owners for the ensured cache at the time of the probe. |

On gRPC v1 the probe opens a dedicated subchannel offering CacheService
4 through 1. Its selected version can differ from the ordinary session's
version. On version 4 it ensures the cache, sends request 31, checks the
response's request ID, cache ID, operation order, states and guard lengths,
and waits for the matching completion. It then drops the stream. Earlier
versions, gRPC v0 and native Extend report `CapabilityUnknown` for effective
support. They do not issue request 31. The same is true of a ready native
NamedCache 13 with maintained aggregation support in its message factory.

| State | Evidence |
| --- | --- |
| `CapabilityUnknown` | No effective discovery protocol, unrecognized operation or incomplete implementation evidence. |
| `CapabilitySupported` | The route and every required current storage owner affirm this contract. |
| `CapabilityUnsupported` | The route or an owner explicitly lacks the implementation. |
| `CapabilityUnavailable` | An owner is missing, coverage is incomplete or ownership is changing. |

## Require fresh guards

Select `coherence.WithGuardedCacheOperations()` when creating a gRPC session
to require discovery before these calls. This setting is rejected on
Extend. It leaves default expiry, single puts, ordinary cache requests and
the session's protocol negotiation unchanged. Without the option the
existing operation paths and deployment checks continue to apply.

| Operation | Guarded calls |
| --- | --- |
| 1 · `OperationOrderedPages` | Open, continue and explicitly replay a [forward query](query-paging.md#ordered-grpc-pages). The cursor keeps one stream. Release uses the ordinary cleanup request. |
| 2 · `OperationBulkExpiry` | Nonzero `PutAllWithExpiry`, including batches sent by a write bundler. |
| 3 · `OperationConditionalExpiry` | Nonzero `PutIfAbsentWithExpiry`. |
| 4 · `OperationContinuousAggregation` | Register, query or remove a maintained definition. Each call probes its own dedicated stream. A local release leaves the shared definition installed. |
| 5 · `OperationManagedTrigger` | Reserved for managed trigger ownership. The client has no handler. |

For operations 2 and 3 a positive whole-millisecond TTL or `ExpiryNever`
still requires [independently verified deployment settings](extend-migration.md).
Supply `WithVerifiedV1Expiry` for the appropriate operations and member
UUIDs. Both the ordinary connection and the stream used for the request
must pass the local policy. A probe cannot certify a deployment or add
a proxy to that list.

On the actual operation stream, the client freezes the original payload,
ensures the cache and probes its operation. Only a supported result carries
a 16-byte guard. Request 32 pairs that guard with the original payload,
operation and ensured cache on the same connection. If the probe returns
another state, use `errors.As` with `*coherence.CapabilityError` to inspect
the operation and state. An older protocol cannot satisfy the guard
requirement. Ordinary cache operations remain available.

Every new call checks again. A gap, truncate or release invalidates
in-flight observations. A new handle or stream starts fresh even when the
name and numeric ID match. The server checks the guard again at dispatch
and can refuse stale evidence. Ownership can change after that check.
A lost mutation confirmation can return `ErrUncertainMutation` together
with the original cause. Reconcile independently before deciding to retry.
The client never replays the mutation or silently switches to an unguarded
request. There is no rollback guarantee.

## Qualification

The [Java contract](https://github.com/oracle/coherence/issues/266) is
deployment-specific. The [external Go consumer](../tools/releasecheck/testdata/capabilities/capabilities_test.go)
uses a fresh suffix, separate proxy and two primary-owning members. It
checks JSON and POF clients against Java and POF storage, an ownerless
service, cross-stream guard refusal and independent observation of an
applied write with its completion withheld. Run it only on an isolated
deployment with the required mappings and independently verified expiry
fixes. A version string alone is insufficient.
