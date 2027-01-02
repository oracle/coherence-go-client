# Moving cache workloads from Extend to Go

Choose the guarantee your application needs before replacing an Extend
handle. This guide covers gRPC, the Go default. See [session transport](session-transport.md)
for the experimental native Extend subset and the
[dual-transport migration checks](transport-consumers.md#migration-checks)
for sharing a cache across providers. A familiar method name alone does not
establish the same event, consistency or lifetime guarantees.

## Query order and ranking

`extractors.NewSafeComparator(property, true)` and
`extractors.ExtractorComparator(property, true)` both request ascending
order. Use `false` for descending order. Older versions reversed this flag
in `NewSafeComparator`. If you relied on its previous order, invert the
flag at that call site. Leave existing `ExtractorComparator` and
`aggregators.TopN` calls unchanged. TopN ranks the smallest values first
with `true` and the largest first with `false`. Tied values are retained
without a guaranteed order among equal-ranked entries.

## Choosing a key format

Use one key schema across writers, direct reads, queries, listeners and
local views. For a JSON object, keep every field in the same order, with
the same names and numeric representations. Equivalent string escapes
are accepted. For example, decoding `{"id":1,"tenant":"east"}` into a
struct containing only `id` would direct a subsequent read to another key.
Similarly, a `math.BigInt` object with value `"1"` cannot be a string key.

Check `errors.Is(err, coherence.ErrInvalidJSONKey)` on keyed results and
on `event.Key()` in an all-entries listener. A key that fails validation
cannot match a key listener or enter a continuous view. The near cache
discards resident data when it cannot identify the key to invalidate.
Use a matching key type to read the cache again. Ordinary JSON values
retain their existing conversions.

For JSON bulk reads, `GetAll` requests each encoded key once and omits
missing entries. For example, `int32(1)` and `int64(1)` in an `[]any`
address one JSON number, distinct from `true` and `"1"`. Use a concrete
comparable struct for object keys. The dynamic `any` decoder supports
scalar keys. A key mapping that drops an identifying field, even through
a custom marshaler, can fail before dispatch.

For a filtered processor, supply an explicit predicate. A nil or typed-nil
filter used to select every entry. `InvokeAllFilter`, `InvokeAllFilterBlind`
and `StreamInvokeAllFilter` now return `ErrMissingInvokeFilter` before
dispatch. Use `filters.Always()` or `InvokeAll` for a deliberate whole-cache
mutation. Read-only queries retain their existing nil-filter behavior.

An explicit nil or empty key slice selects no entries. `InvokeAllKeys`
and `InvokeAllKeysBlind` complete locally without invalidating the near
cache. `AggregateKeys` uses a never-matching filter so the server computes
the empty result for each aggregator. For example, Count returns zero
and Sum returns nil. On v2.3.1, passing zero keys to these three APIs
can select **every entry**, including for mutations. Check the slice length
before calling that release. Use `InvokeAll`, `InvokeAllBlind` or `Aggregate`
for an intentional whole-cache operation.

`PutAll`, `InvokeAllKeys`, `AggregateKeys`, `InKeySet` and embedded
processor maps reject duplicate JSON targets. Check for collisions before
building a Go map if Go equality might already have combined two inputs.
A server may omit a result. A repeated or unrequested result key ends a
keyed stream with `ErrInvalidJSONKey` for JSON or `pof.ErrUnsupported`
for POF. POF compares the complete canonical frame, including numeric
width and the distinction between Binary and string keys. For example,
a response for Long(1) cannot satisfy a request for Integer(1).
Filtered `InvokeAll` also rejects
repeated keys. Rows already delivered remain visible. A failed `GetAll`
does not warm the near cache, and `NearReader.GetAll` returns no partial
batch. An error after dispatch does not imply a processor rolled back.

**Mixed serializers can erase key identity before Go sees it.** A POF
Integer(1) and Long(1) can both reach a JSON client as the same bytes
(`15 31` in hex). With only the Long present, a JSON lookup for 1 can
miss while a query sees the row. With both present, a listener or local
cache can attribute an update to the wrong row. Both incoming keys pass
a JSON round trip. If these keys must stay distinct, use POF end to end
and preserve the widths (`int32` and `int64` in Go), or choose distinct
application keys before storing them.

## Server compatibility and expiry

A proxy's reported version identifies a release family. Two snapshots with
the same label can have different behavior. The examples below identify
verified Coherence CE artifacts, without implying a minimum supported version.
Build numbers refer to published 27.01 snapshots unless otherwise stated.

| Operation | Deployment evidence | Go behavior |
| --- | --- | --- |
| Multi-entry POF `PutAll` with a `pof.BinaryKey` | [Coherence #255](https://github.com/oracle/coherence/issues/255) can change keys and store nulls on v1 with Java storage. | Verify the server fix before using this combination. See [Binary key checks](#binary-key-checks). |
| Bulk TTL and insert-only TTL | [Bulk fix](https://github.com/oracle/coherence/issues/234) and [conditional fix](https://github.com/oracle/coherence/issues/235) verified on builds 68 and 82. Affected v1 proxies can store nulls for a whole batch or ignore a conditional TTL. | v0 accepts both. v1 requires independent opt-in per operation and proxy for nonzero TTLs. |
| Sorted queries and numbered pages | [Equal ranks](https://github.com/oracle/coherence/issues/228) and [LimitFilter](https://github.com/oracle/coherence/issues/248) verified together on build 82. | Qualify the deployed proxy before using QueryPager. Single-query streaming still depends on the server for sort order and completeness. |
| Expiry events and reconnect | v0 lacks the expiry flag. [Listener recovery after graceful proxy stop](https://github.com/oracle/coherence/issues/236) verified on build 69. | Check flag availability. Treat a listener gap as a reason to reload local state. |
| Server-maintained aggregates | CacheService protocol 2 on the proxy plus compatible storage owners. An older owner can veto registration. | Handle registration errors separately from ordinary cache access. |
| Byte vectors with squared L2 | [Incorrect distances on CE 15.1.1-0-6](https://github.com/oracle/coherence/issues/239) depend on storage code. | This combination stays disabled. A verified proxy alone cannot establish storage support. |

### Binary key checks

A successful `PutAll` and the expected cache size can both hide data loss.
With a POF session and Java storage, writing `"one"` and
`pof.BinaryKey("\x00\xff")` together through v1 left two different Binary
keys, each mapped to null. Both original lookups missed. The same two-key
case failed on CE 14.1.2-0-10, 15.1.1-0-6, 26.1.0-0-0, 26.10 and 27.01
snapshot build 82. The v0 and POF-storage controls preserved both rows.

The defect depends on which key the server encounters first. Even a
successful 32-entry mixed batch cannot establish compatibility. Check
the [two-key regression](../test/pof/README.md#qualifying-binary-key-bulk-writes)
against the deployed server build before relying on this combination.
Go sends the batch as supplied. It cannot detect the changed rows from
the acknowledgement. Do not blindly retry an acknowledged batch.

`PutAllWithExpiry` with zero uses the same path. Nonzero TTLs have
different expiry semantics and separate verification requirements.
`WithVerifiedV1Expiry` does not certify the default bulk-write path.

### Enabling verified v1 expiry

Leave the defaults in place unless you control and have verified the deployment.
Confirm the deployed fixes on a disposable cache with the same format and
storage configuration. Check stored values, including nulls and overwrites,
and verify that a failed conditional insert preserves both the value and the
absolute expiry. A successful RPC or key presence alone can hide data loss.
See the [independent storage checks](../test/pof/expiry_test.go).

Obtain the live proxy member UUID from trusted deployment inventory. On the
proxy JVM, use `HexFormat.of().formatHex(CacheFactory.getCluster().getLocalMember().getUuid().toByteArray())`.
This is a 64-character hex string. Use one entry per verified proxy, enabling
only the operations you tested. For example, given the usual connection
options and a UUID from that inventory, permit only bulk TTLs.

```go
func openCacheSession(ctx context.Context, verifiedUUID string,
    options ...func(*coherence.SessionOptions)) (*coherence.Session, error) {
    options = append(options, coherence.WithVerifiedV1Expiry(coherence.VerifiedV1Expiry{
        ProxyMemberUUID: verifiedUUID,
        Bulk:            true,
        // Set Conditional to true only after verifying insert-only expiry.
    }))
    return coherence.NewSession(ctx, options...)
}
```

`session.GetCacheServiceInfo()` reports the current UUID, protocol, server
version and local permissions. Never copy an observed ID into the list
automatically. A UUID identifies a running member. It neither authenticates
the endpoint nor attests to its software. Use a trusted connection, verify
each failover target and replace the session with updated configuration
after a restart or deployment change. The client checks the stream again
when building a write and fences requests from older streams. Missing or
unlisted v1 identities keep the default refusals.

* Check `errors.Is` for `coherence.ErrBulkExpiryUnsupported` and
  `coherence.ErrConditionalExpiryUnsupported`. These local refusals send
  no mutation. Do not drop the TTL or replay an uncertain write.
* `WithExpiry` affects `NamedCache.Put` only. `PutWithExpiry` overrides it.
  `PutAll` and `PutIfAbsent` use the server default, as do their explicit
  expiry variants with zero. `coherence.ExpiryNever` is −1 ms and counts
  as nonzero.
* Use positive whole milliseconds up to 2,147,483,647. Single puts round
  a positive duration below 1 ms up to 1 ms. Other fractional durations
  and unsupported negative durations fail locally. This prevents silent
  truncation to a different TTL or to the server default.

## Reading and observing data

| Workload | Go API | What the caller must handle |
| --- | --- | --- |
| Read a filtered result in batches | [StreamEntryPages, StreamKeyPages, StreamValuePages](../test/pof/README.md#filtered-query-pages) | One query is grouped locally. No page number or resume cookie. A short final page can precede an error. Breaking cancels the stream. |
| Observe matching keys | [NewContinuousKeySet](../coherence/key_view.go) | Membership only. Two lite listeners and key queries avoid transferring the source values for this view. Use GetFromSource for an explicit remote read within the predicate. |
| Read matching values locally | [NewContinuousQueryCache](../coherence/view.go) | Wait for a complete image after a gap. Event delivery can lag writes. |
| Keep only a derived value locally | [NewProjectedQueryCache](../coherence/projected_view.go) | A deterministic Go function projects full source values locally. This reduces resident bytes. It still requires full value transfers. |
| Query one committed view locally | [Select and RangeKeys](../coherence/view_query.go) | Select receives detached rows or keys. RangeKeys uses Go ordering on a projection index, skips nulls and preserves ties. |
| Extract a property on the server | [NewExtractedQueryCache](../coherence/server_view.go) | Identity or a property chain. Null results retain membership. On v0 a separate membership check can detect concurrent changes and require a fresh image. |
| Find keys by projected value | [ProjectedQueryCache.Index](../coherence/view_index.go) | Equality uses serialized bytes, including POF numeric widths. A nil lookup finds null projections. Allocate an independent byte budget and recreate the index after a gap. |
| Observe the committed local image | [Changes](../coherence/view_changes.go) | Allow room for initial inserts and ViewSynchronized. Discard the prior image on ViewReset. Changes may coalesce. A slow reader can exhaust its own limits. |
| Select events or index a subset of entries | [Event and query controls](../test/pof/README.md#event-filters-conditional-indexes-and-priority) | Use a POF session for new-value-only events. Remove a conditional index with its original definition. Priority wrappers support server timeouts and scheduling. |
| Receive selected fields from the server | [ListenProjected](../test/pof/README.md#projected-map-events) | The server applies an extractor to the event values. Transformed events go to their filter IDs. Close the subscription explicitly. v0 has no expiry flag. |
| Maintain a numeric result or distinct set in the cluster | [NewContinuousAggregation](../test/pof/README.md#continuous-aggregation) | Register, query and remove a shared definition. Only its owner should remove it. Closing a client does not remove it. |

For compound group keys, [GroupByMulti](../test/pof/README.md#comparison-ranking-and-compound-groups)
returns ordered tuple components and a result for each group. Qualify
JSON-to-POF grouping on the deployed service. For explicit partition queries
use `filters.InPartitions` with the actual service partition count.

For a forward traversal in server order on a qualified CacheService 3
deployment, use [NewOrderedPages](query-paging.md#ordered-grpc-pages).
Each cursor uses a dedicated gRPC stream. Its continuation expires on
that stream and cannot be exchanged with an Extend filter cookie.

For random access on a proxy with the sorted-query and LimitFilter fixes,
use [QueryPager](../coherence/query_pager.go). Each page is a fresh query
with a zero-based page number. Concurrent changes and ties can shift
boundaries. The pager carries no anchor between calls. The streaming APIs below keep one query in flight.

For [unfiltered scans](../test/pof/README.md#paged-iteration) use the
server's paged iterators. A filtered page size limits the batch handed to
your code, not the server's sort or query work. Older proxies can lose
equal-ranked rows during sorting. The client cannot recover a row that
never arrived. See [server ordering](https://github.com/oracle/coherence/issues/228)
and [LimitFilter paging](https://github.com/oracle/coherence/issues/248).

A [maintained aggregate](session-transport.md#maintain-an-aggregate) needs
gRPC CacheService 2 or Extend NamedCache 13 and support on **every storage
owner**. Count and long sum are available across both POF providers. The gRPC v1 service name alone says nothing about
these capabilities. The ordinary cache session keeps its protocol.
Treat a service rejection as an error even after successful negotiation.
A one-time aggregate is useful for a fresh result, but has no registration
lifetime.

## Choosing a near cache

A near cache serves previously read keys. A continuous view maintains the
matching population. Neither guarantees immediate visibility of peer writes.
For an independent local lifetime use [NewNearReader or NewEncodedNearReader](../test/pof/README.md#independent-near-cache-readers).
Closing a reader leaves the backing handle and siblings usable.

| Extend strategy | Go choice and trade-off |
| --- | --- |
| All keys | Use ListenAllInvalidate with a positive entry or byte bound in JSON or POF. Each observed change evicts the affected entry. A subsequent miss reads the source. JSON and POF handles also offer ListenAll to refresh residents from full events. Independent readers use invalidation. |
| Present keys | Use ListenPresent for sparse access. Each first cacheable read waits for a lite key subscription. Concurrent readers share the wire route. Missing keys and evicted entries release unused subscriptions. Cold bulk reads can require many acknowledgements. |
| Automatic | ListenAuto currently selects ListenPresent, as in [C++ Extend](https://github.com/oracle/coherence-cpp-extend-client/blob/8bd4a5287464a451ec1ca7d7a899d6e3f89d148d/src/coherence/net/cache/CachingMap.cpp#L1612-L1635). Neither mode switches strategies based on traffic. |
| Logical | [Extend filters synthetic deletes](near-and-trigger-lifecycle.md#logical-invalidation). Go evicts on every observed delete. Synthetic alone does not distinguish expiry from eviction. |
| No listener | For immutable or versioned data, [ListenNone](near-and-trigger-lifecycle.md#listener-free-caching) on independent readers requires a positive TTL and a capacity bound. Omit the front for direct reads. |

Invalidation uses the original key identity even when a shared listener
also receives full values. Reads bypass the local image during recovery.
For POF, a handle using ListenAll refreshes residents from full events.
Independent readers invalidate by default. A listener-free reader can
return a deleted value until the local deadline, even after remote expiry.
Go continues to evict on observed deletes in all event-based modes.

## Grouping concurrent writes

Use [NewWriteBundler](../coherence/write_bundle.go) for overlapping writes
to one handle when callers need confirmation only. Defer Close after
construction. Like the [Extend bulk write path](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/net/cache/BundlingNamedCache.cpp#L115-L154),
these operations discard previous values. Use ordinary Put or Remove to
retrieve the old value atomically. Reading it first can race another writer.

One worker dispatches batches in admission order. The configured size bounds
each request. The timer starts with its first admitted write. A repeated
key, different expiry or transition between Put and Remove starts another
batch. Calls carrying outgoing gRPC metadata run separately. Ordering applies
within one bundler. Separate writers may interleave.

* Put inherits the source default expiry. PutWithExpiry accepts a whole
  millisecond duration, zero for the server default or ExpiryNever.
  On native Extend, check the [bundled expiry requirements](session-transport.md#bundling-concurrent-calls)
  even for a singleton. On gRPC, the [PutAll safeguards](#server-compatibility-and-expiry)
  apply. Check [Java #255](https://github.com/oracle/coherence/issues/255) before
  using binary keys with a converting store.
* Remove uses a conditional removal processor and requires a complete
  response for each requested key. An absent key succeeds. For gRPC v0, qualify
  [InvokeAll failure propagation](https://github.com/oracle/coherence/issues/253)
  on the deployed proxy. A terminal error can follow partial mutation.
* Caller deadlines include queuing. Cancellation before the worker commits
  the batch to dispatch drops that write. After dispatch the caller can stop
  waiting while the shared request continues under the session timeout.
  Check for `ErrUncertainMutation` as well as the cancellation cause. Local
  near caches are invalidated before and after each request.
* A failed dispatched batch fails its waiting callers and stops the worker.
  Close also cancels pending work and leaves the source open. Neither action
  can roll back server changes. Resolve unknown outcomes from authoritative
  state before creating another bundler. The worker never retries a mutation.

## Grouping concurrent reads

Share one [ReadBundler](../coherence/read_bundle.go) per source for overlapping
Get calls. Choose the caller count and maximum delay. A full batch starts
immediately. The collection delay counts toward each caller's request
deadline. A later call cannot join a request already sent to the server.

On either transport the reader issues GetAll directly, bypassing near caches. Duplicate keys
share a request but each caller gets its own decoded result. Transport and
unexpected-row errors fail the batch, while a value decoding failure affects
only the callers for that value. Cancellation removes one caller and the last
departure cancels the RPC. Requests carrying outgoing gRPC metadata run
separately. Close cancels outstanding reads and leaves the source open.

Each batch buffers up to one value per requested key until clean completion.
Choose a batch size suitable for the expected value sizes. This API adds no
write buffering, transaction boundaries or ordering across concurrent calls.

## Operations within a continuous view

[AggregateView](../coherence/view_source.go) runs one server aggregation
under the exact predicate frozen when the view opened. It sees **original
source values**, including for projected views. The local image may lag
changes at the service. To calculate over one committed image instead,
take a snapshot or use Select and reduce the detached rows locally.

```go
count, err := coherence.AggregateView(ctx, activeAccounts, aggregators.Count())
value, present, err := activeKeys.GetFromSource(ctx, customerID)
```

On a keys-only view, GetFromSource checks membership at the server and
returns a detached value without storing it. A matching mapped null has
`present == true` and a nil value. Excluded and absent keys both return
`present == false`. The query uses the repair planner. A key that cannot
be embedded safely requires a filtered scan. Both read operations abandon
their answers on close or loss of the admitting generation.

For [local selection](local-view-selection.md), index complete source
values or project a search field and index the projection. Each local
index has its own byte limit and must be rebuilt on a new generation.
Use SelectOrdered for deterministic local ordering. Use ChangesForKey
or ChangesWhere to follow a subset of the local image. An index on
the backing cache has a different lifetime and affects server queries.

## Writing safely

The [Extend continuous query cache](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/include/public/coherence/net/cache/ContinuousQueryCache.hpp)
has a wider contract. For predicates depending only on the key, open a
[WritableQueryCache](../coherence/writable_view.go). Each Put or Remove
checks the original frozen predicate on the server inside one single-entry
operation. Put can insert an absent key. Remove requires a present entry.
A false result with no error means the write did not apply. The read-only
image returned by View() follows server events, so reads can lag the reply.
An invocation error withdraws that generation for a fresh scan without
resending the write. Closing prevents new operations and leaves the source
and admitted operations under their existing lifetimes.

Use `coherence.InvokeView[string, int32, int32](ctx, writable, key, processor)`
to run a processor on an existing member of a writable key scope. The
server evaluates presence and the frozen key predicate in the same
invocation. A nil result can mean a failed condition or a null processor
result. Use Put or Remove when you need their explicit decision. The
predicate limits the targeted entry and does not sandbox application code.

For [scoped writes](scoped-writes.md), use the view's PutAll to receive
a decision for each guarded put. InvokeViewFilter and Clear recheck
membership on each entry. NewUpdatingQueryCache allows updates to
current matches of a value predicate, even if the new value will leave
the view. It cannot insert an absent key. A source PutAll or expiry
request has no such membership guard. A prior snapshot or client-side
check can race a write.

For a single existing counter, use one entry processor to increment
the value on the server. In this example the key is a string and the
stored value is a signed 32-bit integer.

```go
func increment(ctx context.Context, counters coherence.NamedMap[string, int32], key string) (*int32, error) {
    return coherence.Invoke[string, int32, int32](ctx, counters, key, processors.Increment("", int32(1)))
}
```

Use the [tested processor examples](../test/pof/processor_live_test.go)
for version conflicts and typed operands. For compare-and-set use
ReplaceMapping. For compare-and-delete use RemoveMapping. If you lose
the reply to a write, determine the outcome from authoritative state
or an application operation ID before considering another attempt.
Replaying an increment can apply it twice. A bulk error can follow
partial mutation.

For a predicate that depends on values, a server operation would need to
evaluate current membership and the proposed entry atomically with the
change. Inserts must satisfy the predicate. Replacements require a
matching existing row and a matching proposed row. Removals require
current membership. Missing keys and mapped nulls have different
semantics. Each result must distinguish rejection, confirmed mutation
and unknown outcome. Reconcile affected keys after uncertain outcomes.
Keep projections read-only because there is no general inverse.

## Boundaries that need a separate contract

* **Locks and remote execution.** The [.NET lock contract](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Cache/IConcurrentCache.cs#L56-L89)
  includes ownership across calls and a timed wait. The cache RPCs do
  not offer that contract or an Extend InvocationService endpoint.
  A single-key processor cannot guard a multi-call critical section.
  Use a service with defined ownership, loss and fencing semantics
  when the application needs such coordination.
* **[Cluster-wide triggers](near-and-trigger-lifecycle.md#trigger-ownership).** A map trigger can remain effective after
  the installing session closes. Ordinary listener cleanup cannot
  guarantee removal. Managed installation would need explicit rule
  identity, ownership and verified removal by an authorized operator.
  Keep one administrative owner per service, scope, cache and serialized
  trigger. Retain the exact registration and a removal procedure outside
  the client session. Treat a lost acknowledgement as an unknown install
  or removal. Verify the rule on the service before taking further action,
  including after release, reconnect or shutdown. Go does not reinstall
  triggers during listener recovery.
* **Serialization and messaging.** [POF paths](../test/pof/README.md#key-extraction-and-pof-paths)
  operate on server-side binary entries. For local application records,
  [Property and WithProperty](../coherence/pof/edit.go) preserve unknown
  fields without a registered reader. Paths cross records, collections
  and arrays, including sparse slots. Dense positions allow replacement
  only. Property paths stop at maps. Use [direct map edits](local-pof-deltas.md)
  on the map frame, then put that frame back into its parent. ExtractDelta
  and ApplyDelta operate locally on complete frames. Edit paths and
  deltas exclude reference graphs. Use the separate graph API below.
  [Messaging capabilities](../README.md#messaging-capabilities) are
  tested against Java peers. Their scope is independent of Extend cache
  compatibility.

## Reference-enabled records

For a reference-enabled POF peer, [EncodeGraph and DecodeGraph](../coherence/pof/graph.go)
preserve shared and cyclic references between unbound application records.
Use an independent identity table per frame. The default typed codecs still
reject references. See [the Java examples](../test/pof/README.md#references-between-application-records).

## Remote services

See [Remote locks and InvocationService](extend-services.md) for the C++ and
.NET behavior, available gRPC operations and migration choices.

## Empty logical filters

With zero children, `filters.All()` matches **every entry** and
`filters.Any()` matches none. This also applies to a slice expanded as
`filters.All(parts...)` when the slice is nil. Earlier JSON requests could
fail at the service for either empty group. Check the length before a
bulk mutation if an empty list should leave the cache unchanged. Use
`filters.Never()` to select nothing explicitly. An empty key selection
on `InvokeAllKeys` still selects nothing.

## Listener predicates

Pass a map event filter directly to a listener. For ordinary queries, page
constructors, aggregations or processor conditions, use its value predicate
instead. Event selectors do not become value predicates under a logical
operator. For example, use `filters.Not(active)` in a query and
`filters.NewEventFilter(filters.MaskInserted, active)` on a listener.
