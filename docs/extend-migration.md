# Moving cache workloads from Extend to Go

Choose the guarantee your application needs before replacing an Extend
handle. Go connects over gRPC. A familiar method name alone does not
establish the same event, consistency or lifetime guarantees.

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

**Mixed serializers can erase key identity before Go sees it.** A POF
Integer(1) and Long(1) can both reach a JSON client as the same bytes
(`15 31` in hex). With only the Long present, a JSON lookup for 1 can
miss while a query sees the row. With both present, a listener or local
cache can attribute an update to the wrong row. Both incoming keys pass
a JSON round trip. If these keys must stay distinct, use POF end to end
and preserve the widths (`int32` and `int64` in Go), or choose distinct
application keys before storing them.

## Reading and observing data

| Workload | Go API | What the caller must handle |
| --- | --- | --- |
| Read a filtered result in batches | [StreamEntryPages, StreamKeyPages, StreamValuePages](../test/pof/README.md#filtered-query-pages) | One query is grouped locally. No page number or resume cookie. A short final page can precede an error. Breaking cancels the stream. |
| Observe matching keys | [NewContinuousKeySet](../coherence/key_view.go) | Membership only. Two lite listeners and key queries avoid transferring the source values for this view. Read the source separately if you need a value. |
| Read matching values locally | [NewContinuousQueryCache](../coherence/view.go) | Wait for a complete image after a gap. Event delivery can lag writes. |
| Keep only a derived value locally | [NewProjectedQueryCache](../coherence/projected_view.go) | A deterministic Go function projects full source values locally. This reduces resident bytes. It still requires full value transfers. |
| Query one committed view locally | [Select and RangeKeys](../coherence/view_query.go) | Select receives detached rows or keys. RangeKeys uses Go ordering on a projection index, skips nulls and preserves ties. |
| Extract a property on the server | [NewExtractedQueryCache](../coherence/server_view.go) | Identity or a property chain. Null results retain membership. On v0 a separate membership check can detect concurrent changes and require a fresh image. |
| Find keys by projected value | [ProjectedQueryCache.Index](../coherence/view_index.go) | Equality uses serialized bytes, including POF numeric widths. A nil lookup finds null projections. Allocate an independent byte budget and recreate the index after a gap. |
| Observe the committed local image | [Changes](../coherence/view_changes.go) | Allow room for initial inserts and ViewSynchronized. Discard the prior image on ViewReset. Changes may coalesce. A slow reader can exhaust its own limits. |
| Select events or index a subset of entries | [Event and query controls](../test/pof/README.md#event-filters-conditional-indexes-and-priority) | Use a POF session for new-value-only events. Remove a conditional index with its original definition. Priority wrappers support server timeouts and scheduling. |
| Receive selected fields from the server | [ListenProjected](../test/pof/README.md#projected-map-events) | The server applies an extractor to the event values. Transformed events go to their filter IDs. Close the subscription explicitly. v0 has no expiry flag. |
| Maintain a numeric result or distinct set in the cluster | [NewContinuousAggregation](../test/pof/README.md#continuous-aggregation) | Register, query and remove a shared definition. Only its owner should remove it. Closing a client does not remove it. |

For random access on a proxy with the sorted-query and LimitFilter fixes,
use [QueryPager](../coherence/query_pager.go). Each page is a fresh query
with a zero-based page number. Concurrent changes and ties can shift
boundaries. The streaming APIs below keep one query in flight.

For [unfiltered scans](../test/pof/README.md#paged-iteration) use the
server's paged iterators. A filtered page size limits the batch handed to
your code, not the server's sort or query work. Older proxies can lose
equal-ranked rows during sorting. The client cannot recover a row that
never arrived. See [server ordering](https://github.com/oracle/coherence/issues/228)
and [LimitFilter paging](https://github.com/oracle/coherence/issues/248).

A continuous aggregate needs both CacheService protocol 2 and support on
**every storage owner**. The gRPC v1 service name alone says nothing about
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
| All keys | Use ListenAllInvalidate with a positive entry or byte bound in JSON or POF. Each observed change evicts the affected entry. A subsequent miss reads the source. JSON cache handles also offer ListenAll to refresh resident values on updates. |
| Present keys | Use ListenPresent for sparse access. Each first cacheable read waits for a lite key subscription. Concurrent readers share the wire route. Missing keys and evicted entries release unused subscriptions. Cold bulk reads can require many acknowledgements. |
| Automatic | ListenAuto currently selects ListenPresent, as in [C++ Extend](https://github.com/oracle/coherence-cpp-extend-client/blob/8bd4a5287464a451ec1ca7d7a899d6e3f89d148d/src/coherence/net/cache/CachingMap.cpp#L1612-L1635). Neither mode switches strategies based on traffic. |
| Logical | [Ignoring synthetic events](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/include/public/coherence/net/cache/CachingMap.hpp#L60-L82) can retain expired or evicted entries. Go invalidates these too. Synthetic alone does not distinguish expiry from other causes. |
| No listener | Omit the near cache for remote reads. A local TTL limits residency and does not disable the invalidation subscription. A listener-free local copy would require an explicit tolerance for stale data. |

Invalidation uses the original key identity even when a shared listener
also receives full values. Reads bypass the local image during recovery.
POF readers preserve key widths and owned frames. Refresh would also have
to verify each incoming payload, avoid caching a transformed value and
fence late fills and old generations. Use invalidation for POF today.

## Grouping concurrent reads

Share one [ReadBundler](../coherence/read_bundle.go) per source for overlapping
Get calls. Choose the caller count and maximum delay. A full batch starts
immediately. The collection delay counts toward each caller's request
deadline. A later call cannot join a request already sent to the server.

The reader issues GetAll directly, bypassing near caches. Duplicate keys
share a request but each caller gets its own decoded result. Transport and
unexpected-row errors fail the batch, while a value decoding failure affects
only the callers for that value. Cancellation removes one caller and the last
departure cancels the RPC. Requests carrying outgoing gRPC metadata run
separately. Close cancels outstanding reads and leaves the source open.

Each batch buffers up to one value per requested key until clean completion.
Choose a batch size suitable for the expected value sizes. This API adds no
write buffering, transaction boundaries or ordering across concurrent calls.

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
* **Cluster-wide triggers.** A map trigger can remain effective after
  the installing session closes. Ordinary listener cleanup cannot
  guarantee removal. Managed installation would need explicit rule
  identity, ownership and verified removal by an authorized operator.
* **Expiry.** Nonzero bulk and conditional expiry remain guarded on
  v1. Confirm actual server capabilities before relying on fixes for
  [bulk writes](https://github.com/oracle/coherence/issues/234) and
  [conditional writes](https://github.com/oracle/coherence/issues/235).
  Never drop an expiry parameter to make an operation succeed.
* **Serialization and messaging.** [POF paths](../test/pof/README.md#key-extraction-and-pof-paths)
  operate on server-side binary entries. For local application records,
  [Property and WithProperty](../coherence/pof/edit.go) preserve unknown
  fields without a registered reader. They do not traverse collections
  or resolve graph references.
  [Messaging capabilities](../README.md#messaging-capabilities) are
  tested against Java peers. Their scope is independent of Extend cache
  compatibility.

## Reference-enabled records

For a reference-enabled POF peer, [EncodeGraph and DecodeGraph](../coherence/pof/graph.go)
preserve shared and cyclic references between unbound application records.
Use an independent identity table per frame. The default typed codecs still
reject references. See [the Java examples](../test/pof/README.md#references-between-application-records).
