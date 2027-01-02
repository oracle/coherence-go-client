# Choosing a session transport

`coherence.NewSession(ctx, ...)` defaults to gRPC and JSON. To select gRPC
explicitly, add `coherence.WithTransport(coherence.TransportGRPC)`. Existing
gRPC v1/v0 negotiation, TLS, discovery and serializer options still apply.
A second selection, even of the same transport, is an error.

The experimental Extend adapter in this source tree supports POF caches,
Topics and verified cache-backed queues over native TCP. Use a separate
session for each provider. See [using both transports](transport-consumers.md)
for the installed consumer checks and migration guidance.
An unavailable endpoint or an unsupported operation never switches providers.

## Sharing map and cache handles

Use `coherence.WithSharedCacheHandles()` when opening a session to use
one owner per cache name with either transport. Extend always uses this
policy. On gRPC it is opt-in because existing programs can keep a
`NamedMap` and a `NamedCache` with the same name, different value types
or near-cache settings, and release them independently. Changing that
default could invalidate a live reader when a writer calls `Release`.
Explicitly selecting `TransportGRPC` preserves the existing default too.

| Within a session | Default gRPC | Shared gRPC and native Extend |
| --- | --- | --- |
| Same name and compatible options | One handle per accessor | Both accessors return the same handle in either order |
| Type binding | Independent for map and cache | Exact key and value types, including `pof.RawValue` |
| Local release | Retires all aliases of that accessor | Retires all aliases of both accessors |
| Server destroy | Affects the backing cache across sessions | Same |

Shared handles require a nonblank name. Repeat matching near-cache
settings on every acquisition. A map cannot use a nonzero default
expiry. A map and a cache can therefore share a handle only at the
zero default. Cache-only callers can omit a previously configured
expiry or specify the same effective duration. Use `PutWithExpiry`
for individual writes on a shared zero-default cache.

In shared mode, release before changing types or options, or open a
second session for a simultaneous raw or typed handle. A fresh handle
can still read the data. Releasing an old alias again has no effect.
Closing one session leaves the others usable. Use `Destroy` only when
you intend to remove the data for everyone.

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

In an application, reuse the session and cache across calls. For local
plaintext connections, use a numeric loopback address with a nonzero port.
Extend ignores the gRPC address and TLS environment variables. Use
`WithPOFRegistry` to register user types before opening the session. The
session takes a snapshot of those registrations. Use lossless POF keys and agree on
[association rules](#keys-and-bulk-writes) with all writers.

## Discover a proxy and verify its identity

For a direct TLS connection, specify `WithAddress("proxy.example.com:18845")`
and `WithTLSConfig` with the deployment's trust settings. For discovery,
use the NameService host, port and cluster name. This example assumes the
server certificate covers `proxy.example.com` and uses system trust roots.

```go
session, err := coherence.NewSession(ctx,
    coherence.WithTransport(coherence.TransportExtend),
    coherence.WithFormat("pof"),
    coherence.WithAddress("coherence:///directory.example.com:7574/Orders"),
    coherence.WithScope("tenant"),
    coherence.WithExtendProxy("SecureProxy"),
    coherence.WithTLSConfig(&tls.Config{ServerName: "proxy.example.com"}),
)
```

This uses `crypto/tls`. The temporary NameService v1 connection goes to
the named cluster on multiplexed subport 3. It sends the lookup name
`tenant:SecureProxy` in cleartext and carries no client certificate or
application identity. Use a trusted discovery network. The service name
can also be supplied as `WithExtendProxy("tenant:SecureProxy")` without
`WithScope`. For direct TCP, the proxy name is optional. A missing lookup
returns `ErrExtendProxyNotFound`. An unreachable directory, wrong cluster
or malformed reply fails the call. There is no default proxy fallback.

Use a regular TCP port in `WithAddress`. NameService and proxy redirects
can advertise a multiplexed destination, including one on a TCP port above
32767. Go connects to the decoded base port and sends the subport header
before starting TLS.

* The client verifies TLS against the configured server name, defaulting
  to the host in `WithAddress`. Choose an explicit name for a proxy with
  a different certificate identity. Discovery, redirect and recovery keep
  the same authority. The client tries one ordered list of up to 32
  redirect targets. Only a failed TCP dial advances to the next candidate.
  A TLS or identity refusal ends the attempt. Plaintext still requires
  numeric loopback at every hop.
* For mutual TLS, supply a client certificate in the TLS config. As an
  alternative to `WithTLSConfig`, use `WithTLSCertsPath` for a PEM trust
  bundle and optionally `WithTLSClientCert` with `WithTLSClientKey`.
  Files load once when the session opens. Certificate verification cannot
  be disabled. Keep application keys and TLS callbacks valid for the
  lifetime of the session.
* If a deployment has an identity asserter, `WithExtendIdentityToken`
  accepts its pre-serialized identity bytes over TLS. The adapter copies
  the token and uses it on proxy connection and channel opens. It does
  not create credentials, refresh tokens or retry anonymously after
  refusal. The stock hardened CE test rejects a Java Subject.

`WithRequestTimeout` supplies the default deadline. One caller budget covers
queueing, discovery, dialing, TLS, protocol and cache-channel negotiation
and the operation. Each wire exchange is capped at ten seconds and 16 MiB.
Requests are serialized per connection. gRPC interceptors,
JSON number options, verified v1 expiry and nonzero ready or disconnect
timeouts are rejected.

## Check capabilities

Use [per-cache capability checks](cache-capabilities.md) to inspect individual
operations or require fresh owner evidence for sensitive gRPC calls.

`session.GetTransport()` identifies the selected adapter.
`session.Capabilities()` returns a value snapshot of protocol versions and
client operations. A connected Extend cache uses Messaging 3,
CacheService 1 or 2 and NamedCache 10 through 13. A gRPC session reports its ordinary
cache protocol version and leaves the Extend-specific versions zero.
These numbers belong to different protocols. They cannot establish
storage-owner eligibility or deployment-specific fixes. The gRPC diagnostic
`GetCacheServiceInfo` returns `ErrUnsupportedOperation` on Extend and
`GetProtocolVersion` returns -1 there. Closed sessions advertise no operations.

| Operation | Extend session |
| --- | --- |
| `GetNamedMap`, `GetNamedCache` | One shared handle per exact nonblank name and key/value type pair. A conflicting type fails until release. |
| `Get`, `Lookup`, `GetOrDefault`, `ContainsKey` | One singleton GetAll request. Only absence selects the default. |
| `Put`, `PutWithExpiry`, `Remove` | Return the previous value from the same request. |
| `Size`, `IsEmpty`, `Clear`, `ContainsEntry`, `ContainsValue` | Supported. Clear preserves the cache. |
| `GetAll`, `PutAll`, `PutAllWithExpiry` | Bulk access with serialized key validation. |
| [Read and write bundlers](#bundling-concurrent-calls) | Concurrent reads share GetAll. Writes return confirmation only. Nonzero bundled expiry requires NamedCache 11 or later and processor 493. |
| `PutIfAbsent`, `PutIfAbsentWithExpiry`, `Replace`, `ReplaceMapping`, `RemoveMapping` | Server-side, single-entry operations. |
| Typed processors, one-shot aggregators, indexes and queries | Supported within the POF and traversal limits below. |
| `Release` | Retires every alias and emits a local release event. Reacquisition leaves stored data intact. A stale release cannot retire a replacement. |
| `Close` | Closes this session only. Other sessions keep their own handles and connections. |
| Key and filter listeners | Full and lite, priming for explicit keys, event projections and expiry metadata. |
| Near caches and continuous views | Event-driven near caches, independent readers and bounded continuous query caches. |
| `Truncate`, `Destroy` | Truncate clears data without individual deletes. Destroy deactivates the cache across the cluster. |
| [Topics](#native-extend-topics) | Opt in with `WithPOFMessaging()`. Requires the separate TopicService 1 and NamedTopic 1 protocols. |
| [FIFO queues and deques](#native-extend-queues) | Requires POF messaging and a verified, Java-provisioned simple queue for each name. |
| Cache and map `IsReady` | NamedCache 11 or later checks storage readiness. Version 10 returns `ErrUnsupportedOperation`. |
| [Maintained count and long sum](#maintain-an-aggregate) | NamedCache 13 and compatible storage owners. Both operations require POF on Extend. |
| Other remote operations | Unsupported, including paged queues. |

For a typed value, `Lookup` returns `nil, false, nil` for absence,
`nil, true, nil` for mapped null, and a non-nil pointer for zero.
`pof.RawValue` retains the explicit null frame. Use `Lookup` when presence
matters. Unsupported operations report `coherence.ErrUnsupportedOperation`
through the method error or result stream. Lifecycle listeners can observe
local release, truncation and remote cache deactivation.

The legacy method `cache.InvokeAll` on session-created handles now
returns a stream error on both providers. Use the typed package functions instead.

### Cache readiness

Extend negotiates the versions again on each new proxy connection. Use
`session.Capabilities().NamedCacheVersion` for diagnostics. A retained
handle can move to a different version after reconnect, so check the
result of each `IsReady(ctx)` call.

* On version 11 or later, `true, nil` means the cache is ready at the time of the
  request. A service with no storage members can return `false, nil`.
* On version 10, `errors.Is(err, coherence.ErrUnsupportedOperation)` reports
  that the client cannot ask the proxy. Ordinary cache operations remain
  available. No readiness request goes on the wire.
* Handle cancellation, connection failures and invalid replies as errors.
  A successful connection alone tells you nothing about storage readiness.

The gRPC default and its readiness behavior are unchanged. Queue readiness
is a separate operation.

### Maintain an aggregate

Use `NewContinuousAggregation` to read a running result maintained by the
cache service. This example uses a cache with signed 64-bit values. The
application owns the definition and removes it during shutdown.

```go
amount := extractors.Identity[int64]()
positive := filters.Greater(amount, int64(0))
total, err := coherence.NewContinuousAggregation(cache, positive, aggregators.LongSum(amount))
if err != nil {
    return err
}
if err = total.Register(ctx); err != nil {
    return err
}
defer func() {
    cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := total.Remove(cleanup); err != nil {
        log.Print(err)
    }
}()
value, err := total.Query(ctx)
if err != nil {
    return err
}
if value != nil {
    fmt.Println(*value)
}
```

* Extend supports `Count()` and `LongSum(extractor)` with supported view
  predicates. Empty selections return a count of zero or a nil sum.
  Long sums use Java signed 64-bit arithmetic. Use `AggregateFilter` for
  one calculation or a continuous query cache for a local view of entries.
* The constructor freezes the controls locally. Each call checks the current
  channel, including after reconnect. On NamedCache 10–12, use `errors.Is`
  with `ErrContinuousAggregationUnsupported` or `ErrUnsupportedOperation`.
  No request 62 is sent. A v13 service can still refuse the operation if any
  storage owner lacks support, even when `IsReady` returns true.
* Equivalent cache, predicate and aggregator definitions share one registration,
  including across Extend and gRPC POF sessions with matching schemas.
  gRPC uses a dedicated CacheService 2 subchannel. The ordinary gRPC protocol
  stays unchanged. A different definition needs its own registration.
* Releasing the handle or closing a session leaves the definition on the
  service. Only the application managing the shared definition should call
  `Remove`. A lost registration or removal confirmation can return
  `ErrUncertainMutation`. Reconcile with the service before deciding what
  to do next. The client never replays the operation.

### Propagate a trace to Java

Use `coherence.WithExtendTrace` to pass a [W3C Trace Context](https://www.w3.org/TR/trace-context/)
parent from your tracing library. For example, after injecting the current
span into an HTTP header carrier, pass just the two tracing headers.

```go
traced, err := coherence.WithExtendTrace(ctx, headers.Get("traceparent"), headers.Get("tracestate"))
if err != nil {
    return err
}
value, err := counts.Get(traced, "orders")
```

Pass a version `00` parent and optional state (up to 32 members and 512
bytes). A malformed parent, a state without a parent or an invalid state
returns an error. Two empty strings clear an inherited trace. The adapter
never forwards baggage or arbitrary headers. A normal context sends no
trace properties. An instrumented server may still start its own trace.

CacheService 2 carries the parent on ensure and destroy requests.
NamedCache 12 or later carries it on individual operations, including listener
changes and each query fragment. The session checks each negotiated
version independently, including after reconnect. Older factories omit
the field and continue processing the request. Acquiring a cache with
`GetNamedCache` takes no caller context, so its initial ensure is untraced.
A caller with an explicit Extend trace uses a separate request in a read
or write bundler to keep other callers' work out of its trace.

Inside an entry listener, `parent, state, ok := coherence.ExtendEventTrace(event)`
returns the remote context carried by that event. When `ok` is true,
extract it as a remote parent in your tracing library to start a child
span. An event with missing or invalid metadata has no parent. It never
inherits the registration's context or a previous callback's context.

This is propagation only. The Go client creates no spans and installs no
exporter. gRPC, Topics and NameService requests do not use these headers.
[gRPC measurements](rpc-metrics.md) count RPCs or streams. A single
stream can serve many cache operations.

## Native Extend cache operations

Use the same typed filters, extractors, processors and one-shot aggregators
as on a POF gRPC session. The adapter encodes protocol objects separately
from cache data. It uses the POF types
registered on the proxy and storage members. The interoperability tests
use matching POF storage and a stock CE 26.10 POF proxy. Other serializer
combinations have no qualification here.

```go
func total(ctx context.Context, session *coherence.Session) (*int64, error) {
    balances, err := coherence.GetNamedCache[string, int64](session, "balances")
    if err != nil {
        return nil, err
    }
    amount := extractors.Identity[int64]()
    return coherence.AggregateFilter(ctx, balances,
        filters.Greater(amount, int64(0)), aggregators.LongSum(amount))
}
```

The example uses `context` and the `coherence`, `coherence/extractors`,
`coherence/filters` and `coherence/aggregators` packages in this module.

### Keys and bulk writes

Extend adds an integer partition decoration to each key sent as a Binary.
For co-location, implement `coherence.KeyAssociation` on the value type
of a registered fixed-schema key. For example, a key with fields
`Tenant string` and `ID int64` could define the following method.

```go
func (k OrderKey) GetAssociatedKey() any { return k.Tenant }
```

Return a stable POF key of the same type and value as the Java association.
A nil association uses the full key. The routing hash uses the associated
bytes. Membership and duplicate checks use the original full key with only
the routing decoration removed. Keep exact POF widths across writers.
`pof.BinaryKey` and `pof.Binary` carry application bytes, including any
leading bytes that resemble a transport header.

`GetAll` omits missing entries. A stored null still produces a row.
Use `Lookup`, `ReconcileRows` or a nullable result when a zero and a null
must be distinguished. Bulk writes capture the original pairs and encode
all keys before encoding values. This is a shallow snapshot. Avoid modifying
referenced data during a call. Each batch can partially succeed.
After an error, reconcile before deciding which keys still need a write.

### Conditions and expiry

`PutIfAbsent` follows Java Map semantics. It can replace a mapped null.
An operation that inserts only when the key is missing needs a presence
predicate instead. `ReplaceMapping` and `RemoveMapping` require a present
entry and compare using server equality. Each condition and mutation runs
in one entry processor invocation. `ContainsEntry` compares the returned
Binary with the serialized expected value in a single lookup.

Use whole milliseconds through 2147483647, zero for the server default
or `coherence.ExpiryNever`. A single Put rounds a positive duration below
one millisecond up to one millisecond. `WithExpiry` supplies a default for
`NamedCache.Put` and for `Put` on a write bundler created from that cache. Use `PutAllWithExpiry` and
`PutIfAbsentWithExpiry` for explicit batch and conditional TTLs.
These use stock processors on Extend. The separate gRPC v1 deployment
checks and `WithVerifiedV1Expiry` remain specific to gRPC.

### Bundling concurrent calls

Share a `NewReadBundler` or `NewWriteBundler` across callers using the
same map or cache handle. Set a positive maximum group size and delay.
The first caller starts the timer. Close each bundler when finished.
Releasing the source invalidates the bundler even if you reopen the name.

Reads use GetAll (21) directly, bypassing local near caches. Duplicate
keys share one lookup. Each caller decodes its own value after the complete
response arrives. Use the presence flag to distinguish stored null from
absence. Two keys sharing a partition still have separate identities.

Writes capture the serialized key and value before admission. One worker
dispatches in admission order. Repeating a key, changing the expiry or
switching between put and remove starts a new batch. Use ordinary cache
methods if you need previous values.

| Extend operation | Required deployment and result |
| --- | --- |
| Put with zero expiry | PutAll (7) with the service default and one acknowledgment for the batch. |
| Put with positive expiry or `ExpiryNever` | Keyed InvokeAll (54) with POF processor 493 on the proxy and storage members. NamedCache 10 returns `ErrUnsupportedOperation` before dispatch. Verify processor availability separately on NamedCache 11 or later. |
| Remove | Keyed InvokeAll with a composite processor. A complete result is required for each key, including absent keys. |

Cancellation before dispatch drops the caller's write. Once the worker
commits a write to the request, cancellation can return
`ErrUncertainMutation` with the caller's cause. Other callers can still
receive confirmation. Local near readers invalidate affected keys before
and after the request, including on failure. A failed dispatched batch
stops the worker. Any subset of keys may have changed. Reconcile with
storage before submitting more writes. The worker never replays a batch.

### Query and processor results

Use the typed package functions `Invoke`, `InvokeAllKeys`, `InvokeAllFilter`
and `InvokeAll`. A processor can omit rows or return null. Check every
stream error, including after receiving rows. If a later page fails, earlier
results remain visible and mutations may have taken effect. Cancel the
context when leaving a channel early. Breaking an iterator cancels its work.

`StreamEntries`, `StreamKeys`, `StreamValues`, the cache collection methods
and `PagedEntries`, `PagedKeys`, `PagedValues` use ordinary query transfers.
Unrestricted keys use keys-only replies. Explicit key restrictions use
entries to check presence and discard unneeded values after validation. The proxy can split a query or filtered
invocation across several replies. Go returns the opaque partial-response
cookie to that same channel and stops on a repeated cookie, a duplicate
key, a lost connection or a terminal error. A traversal has one deadline,
a 16 MiB frame limit, and maximums of 4,096 replies, 128 MiB of reply bodies,
1,048,576 rows and 64 KiB per cookie.

Use `QueryEntriesBy` or `QueryEntriesOrdered` with explicit row and byte
limits for local ordering after a complete read. `ReconcileRows` preserves
first-request order. These reads offer no snapshot guarantee.

For [numbered Extend pages](query-paging.md#native-extend-pages) use
`NewKeyPager`, `NewEntryPager` or `NewValuePager` on pass-through POF.
Entry and value pagers accept natural scalar `OrderBy` with `Safe(true)` or
`Inverse()`. Ordinary Extend streams still reject remote ordering.
A LimitFilter cookie belongs to its original cache channel. It is separate
from a transfer cookie. Restart with page zero after losing the binding.

## Observe changes over Extend

Use the regular listener and view APIs on an Extend POF session. For example,
an independent reader can invalidate on remote events while a filtered view
tracks membership changes.

```go
counts, err := coherence.GetNamedCache[string, int32](session, "counts")
if err != nil {
    return err
}
defer counts.Release()
reader, err := coherence.NewNearReader(ctx, counts)
if err != nil {
    return err
}
defer reader.Close()
positive := filters.Greater(extractors.Identity[int32](), int32(0))
view, err := coherence.NewContinuousQueryCache(ctx, counts, positive)
if err != nil {
    return err
}
defer view.Close()
```

Allow a separate proxy connection for each cache with listeners and one for
each view. They use the session's discovery, identity and TLS settings.
Registration waits for a matching acknowledgement. Removing one owner keeps
other owners of that selector active. The last removal waits for the
unsubscribe acknowledgement. Already queued callbacks can still run.
User callbacks run on a worker. These versions have no per-request flag for
`SetSynchronous`.

* [Priming](listener-priming.md) uses a short-lived additional connection per
  key after installing the ordinary listener. This keeps the proxy's priming
  state from suppressing old values on later full updates. A refresh targets
  the requesting owner. Recovery primes the remaining owners. Changes can race
  the initial value across connections. A priming request requires protocol 6,
  its explicit event flag requires 7 and expiry metadata requires 9. The Go
  adapter negotiates versions 10 through 13. Transformed values reach only matching filter IDs.
* Near-cache hits can lag a remote write until the notification arrives.
  A detected listener gap revokes pending fills and clears resident entries.
  A no-storage notification on the watched cache is a gap. It does not
  confirm destruction or complete a pending request.
  Reads can bypass the front until every active subscription is acknowledged
  again. A failed listener change can return `ErrListenerUnavailable`.
* A view registers its removal and upsert filters before scanning on the same
  cache channel. It reconciles changes received during the scan before
  publishing the image. A gap or truncate withdraws that image. Use
  `Status` or `WaitReady` during a bounded rebuild. Extend key sets and
  membership scans for extracted views request keys only, including on
  each continuation. Filters can still inspect values on the server.
  An explicit `InKeySet` query or a restricted view repair can otherwise
  include a missing key from a populated partition. For these requests Go
  transfers matching entries and discards unneeded values before application
  decoding. The full transfer counts against the byte limits.
  Full views need entries. Projection queries transfer the extracted
  results. [Wire checks](../coherence/internal/extend/README.md#membership-scans)
  measure the difference on large entries.
* A clean peer close of the watched cache channel is treated as destruction.
  Extend supplies no separate cause for that inference. A lost connection
  alone triggers recovery. Release and session close stop recovery for their
  handles. Reacquire a new handle after release or destruction.

These subscriptions provide neither durable replay nor a point-in-time
snapshot. The client can miss changes during disconnection.

## Recover after a connection failure

### Connection and cache events

`NewSession` opens the initial connection. Adding a listener later does
not replay a `Connected` event. Observe subsequent events with
`session.AddSessionLifecycleListener`. Closing the session is terminal.

| Signal | gRPC | Extend |
| --- | --- | --- |
| `Disconnected` | The shared gRPC channel left the ready state. The client withdraws affected near caches and views before notifying callers. | A foreground cache exchange detected loss of its socket. An idle socket can fail before the next operation detects it. |
| `Reconnected` | The channel returned to ready and the cache listener recovery barrier opened. | A subsequent call opened and negotiated a replacement foreground connection. The cache may still need a new channel. |
| `ViewReset` | Discard the previous image. A stream can fail while the channel stays connected. | Discard the previous image. Each view has a dedicated connection. |

Extend reports foreground transitions in order on a separate goroutine.
A callback may observe a newer connection. Check `ExtendGeneration` and
`ExtendEndpoint` for the current connection. Both clear on detected loss.
The next foreground operation repeats route selection and negotiation,
then ensures the cache on the replacement. Event connections recover
independently and can remain usable across a foreground failure.

A session event cannot establish storage readiness, subscriber ownership
or a complete view. Check `IsReady` on the cache. A near cache needs
acknowledged subscriptions before accepting fills. A view must rebuild
after a gap. Wait for `WaitReady` or a new `ViewSynchronized` notice.
A shared gRPC outage withdraws affected fronts before the first reset
callback. A gap confined to a single view leaves other live streams alone.

Transport loss alone does not confirm a cache destroy. A matching reply
settles a destroy request independently of lifecycle notifications.
Some older gRPC proxies can report `Destroyed` during a graceful shutdown.
See [the server fix](https://github.com/oracle/coherence/issues/236).
The client honors that notification. Upgrade affected proxies before
depending on retained handles across graceful shutdowns.

### When a mutation loses confirmation

Cancellation before dispatch sends no mutation. After possible dispatch,
test `errors.Is(err, coherence.ErrUncertainMutation)` on either transport.
The original failure or cancellation cause remains available through
`errors.Is`. A partial send, a deadline while awaiting the reply, or
loss of the service stream can leave the operation applied. Go does
not replay the operation or switch transports. Check storage through
an independent reader before deciding whether to submit a new write.

The marker covers cache writes and processors, destructive polls, offers,
publishes and explicit commits. A matching server rejection is returned
as an error. Neither a rejection nor a missing uncertainty marker promises
rollback of a batch. A failed result conversion can also follow a successful
operation. Reconcile individual entries or positions as appropriate.

## Native Extend queues

Go can share an existing Java simple FIFO queue or deque over the Extend
cache protocol. The default gRPC transport uses its own QueueService.
Paged queues and queue `IsReady` are unsupported on Extend.

1. Dedicate one distributed POF cache to each queue. Provision it in Java
   using `SimpleNamedMapQueue` or `SimpleNamedMapDeque` with the same name
   as the cache. This installs the ordered queue index. Use a common POF
   configuration, including application type IDs and the element type.
2. Verify the cache, index, queue processors and POF format on **every**
   eligible proxy and storage owner. The tested combination is stock CE
   26.10 with POF on the proxy and storage. Confirm queue expiry behavior
   separately before setting `Expiry: true`.
3. Enable typed POF messaging and reserve each exact name and kind on the
   session. This prevents ordinary Go cache or map access to those names
   in that session. Keep other writers on the same queue contract too.

```go
func enqueue(ctx context.Context, value int64) (int64, error) {
    s, err := coherence.NewSession(ctx,
        coherence.WithTransport(coherence.TransportExtend),
        coherence.WithAddress("127.0.0.1:18845"),
        coherence.WithPlainText(),
        coherence.WithFormat("pof"),
        coherence.WithPOFMessaging(),
        coherence.WithVerifiedExtendQueues(
            coherence.VerifiedExtendQueue{Name: "orders", Type: coherence.Queue},
        ))
    if err != nil {
        return 0, err
    }
    defer s.Close()
    q, err := coherence.GetNamedQueue[int64](ctx, s, "orders", coherence.Queue)
    if err != nil {
        return 0, err
    }
    return coherence.Append(ctx, q, value, 0)
}
```

Use `coherence.Dequeue` and `GetNamedDeQueue` for both ends. Each new
handle opens a dedicated connection with the session's route and security
settings. Go checks for a simple queue index and a working peek before
returning the handle. An unverified name, a paged index or an ordinary
cache fails acquisition. An ensure can create an empty backing cache.
Go never installs or changes an index.

- `OfferTail` and `OfferHead` use the default expiry. `Append` and `Prepend`
  return the signed server index. Check the error first. Both zero and
  negative indices are valid. Capacity refusal returns `ErrQueueFailedOffer`.
- Zero TTL selects the cache default. Positive whole milliseconds and
  `QueueExpiryNever` require a verified QueueOffer v2 deployment and the
  per-name expiry opt-in. Otherwise the client returns
  `ErrQueueExpiryUnsupported` before sending.
- A successful peek or poll returns a pointer to the value, including
  zero, or nil when the server returns no element. Null messages are
  rejected. On CE 26.10, a peek during head expiry can briefly return nil
  before the index advances to a surviving entry. Treat the result as a
  single observation. Go never retries a destructive poll.
- Aliases share one handle per session and name. Release retires them
  together and preserves data. Clear removes entries. An external
  truncate emits a lifecycle event and leaves the handle usable. Destroy
  targets the backing cache by name and requires a service acknowledgement.
  Coordinate destruction and reprovisioning with other users of that name.
- Connection loss retires the handle. Acquire a fresh one explicitly.
  Loss alone does not confirm destruction. An offer, poll, clear or destroy
  that loses confirmation after dispatch can return `ErrUncertainMutation`.
  Reconcile with storage before taking further action. A poll that returns
  an element the client cannot decode has already removed that element.

## Native Extend Topics

Enable typed POF messaging on an Extend session. The proxy must expose
TopicService. A cache handshake alone says nothing about Topics. Go first
opens the cache service and, on explicit refusal of that service channel,
checks whether the proxy supports a Topics-only session. Each named topic,
publisher and subscriber then negotiates Messaging 3, TopicService 1 and
NamedTopic 1 on its own TCP connection using the session's route, TLS and
identity policy. `TopicServiceVersion` and `NamedTopicVersion` report the
profile while a topic channel is open. A failed topic connection leaves
other handles and cache traffic independent.

This example consumes a message from an existing durable group. Create the
group before publishing the first message it needs to receive.

```go
import (
    "context"

    "github.com/oracle/coherence-go-client/v2/coherence"
    "github.com/oracle/coherence-go-client/v2/coherence/subscriber"
)

func consume(ctx context.Context, process func(int64) error) error {
    s, err := coherence.NewSession(ctx,
        coherence.WithTransport(coherence.TransportExtend),
        coherence.WithAddress("127.0.0.1:18845"),
        coherence.WithPlainText(),
        coherence.WithFormat("pof"),
        coherence.WithPOFMessaging(),
    )
    if err != nil {
        return err
    }
    defer s.Close()
    sub, err := coherence.CreateSubscriber[int64](ctx, s, "orders",
        subscriber.InSubscriberGroup("billing"))
    if err != nil {
        return err
    }
    defer sub.Close(ctx)
    rows, err := coherence.ReceiveWait(ctx, sub)
    if err != nil {
        return err
    }
    for _, row := range rows {
        if err = process(*row.Value); err != nil {
            return err
        }
        if _, err = sub.Commit(ctx, row.Channel, row.Position); err != nil {
            return err
        }
    }
    return nil
}
```

The [stock CE 26.10 tests](../coherence/internal/extend/README.md#topic-coverage)
cover the simple subscriber and POF values with a paged topic. Test the
chosen proxy and storage configuration before relying on these operations.

| Handle | Supported profile |
| --- | --- |
| Named topic | `GetNamedTopic`, `ChannelCount`, durable group creation, listing and destruction, `RemainingMessages`, local close and cluster-wide destroy |
| Publisher | `CreatePublisher`, `Publish`, single-channel `PublishBatch` and close |
| Simple subscriber | `CreateSubscriber`, anonymous or durable group, explicit channel assignment for groups, `Receive`, `ReceiveWait`, manual or automatic commit, `OwnedChannels`, `SubscriberHeartbeat`, `SubscriberHeads`, `LastCommitted`, `IsPositionCommitted` and close |

* Use `NamedTopic.CreateSubscriberGroup` and `NamedTopic.DestroySubscriberGroup`
  for group administration. Closing a subscriber leaves its durable group
  intact. Close each handle when done. Session close retires all of them.
* `Receive` returns an empty batch when no messages are available.
  `ReceiveWait` polls only after a successful empty result, under one deadline.
  The default request is one message. `subscriber.WithMaxMessages` bounds a
  batch. The subscriber tracks up to 65,536 outstanding deliveries. Exceeding
  the limit retires the handle.
* Keep the opaque position with its channel and subscriber. Process in channel
  order. Commit advances through the requested position. With
  `subscriber.WithAutoCommit()`, Go commits after decoding and before returning
  the batch to the application. A failure can leave earlier channels committed.
  Use manual commits for processing before acknowledgement.
* An allocation check can race with reassignment. Check the commit result.
  Loss of ownership or a connector disconnect invalidates pending positions.
  Wait for fresh delivery even if the same channel returns. Another member can
  receive an uncommitted message, so make processing safe to repeat.
* `PublishBatch` accepts at most 65,536 values, subject to the proxy's batch
  limit and the 16 MiB frame limit. Inspect each returned status and the error.
  A full topic can acknowledge only a prefix. Only confirmed positions identify
  accepted values.
* Canceling a dispatched request retires that connection. Lost publish or
  commit confirmation can return `ErrUncertainMutation`. Check application
  and group state before deciding how to proceed. Go never replays the request
  or transfers a handle to another socket. Acquire a new handle after loss.

Subscriber filters, transformers, null messages, raw frames, subscriber-based
group destruction and administration by bare proxy ID are outside this profile.

### Subscriber heads and position seek

`coherence.SubscriberHeads(ctx, sub, channels...)` returns the boundary
before the first retained page of each requested, populated channel. An
empty selection means all owned channels. Empty channels have no map entry.
An unowned channel gives `ErrChannelNotAllocated`. A head can have offset
`-1`. Keep the position opaque and use it only with its channel. A head
is neither a delivery receipt nor proof of commit.

**Verify the deployment before enabling seek.** On stock CE 26.10 a simple
subscriber acknowledged a position seek but failed to deliver the next
retained message without another publish. NamedTopic 1 alone cannot detect
this. Check partial and drained reads, actual next delivery and durable
rollback on every eligible proxy and storage configuration with
[`TestJavaSeek`](../coherence/internal/extend/README.md#topic-coverage).
Only then add `coherence.WithVerifiedExtendSeek()` alongside
`coherence.WithPOFMessaging()` on the Extend session. The option records
your verification. Go does no trial seek. Without the option, Extend
returns `ErrUnsupportedOperation` before dispatch. gRPC uses its existing
seek path and does not accept this option.

For example, to read again from the oldest retained page on channel 1,
stop processing and committing earlier deliveries first. This can roll
back the group's durable position and cause redelivery to other members.

```go
heads, err := coherence.SubscriberHeads(ctx, sub, 1)
if err != nil {
    return err
}
if start := heads[1]; start != nil {
    moved, err := coherence.Seek(ctx, sub, 1, start)
    if err != nil {
        return err
    }
    // The server can clamp the target to the retained range.
    log.Printf("moved to %v, next head %v", moved.SeekedTo, moved.Head)
}
```

Go serializes seek with receive, checks ownership and verifies the reported
durable progress for a group. A successful seek clears earlier receipts
only on that channel. Commit only after fresh delivery and processing.
Lost confirmation or an acknowledgement with unverifiable progress
retires that subscriber and returns `ErrUncertainMutation`. Check
`LastCommitted` on a fresh group subscriber before resuming. Some
deployments can report a stale `RemainingMessages` count after a rewind.
Go never automatically repeats a seek.

The simple subscriber uses a native subscriber tails request internally
to avoid querying heads on empty channels. This supplies no public tail
API. Java's position-specific peek requires a channel and a position.
Go's argument-free `Peek` remains unsupported and never consumes a row.
Timestamp seek uses a separate selection rule. Neither timestamp seek
nor the full Java subscriber connector is exposed by this API.
