# Filtered query paging over gRPC and Extend

Choose the operation from the desired navigation behavior.

| Goal | Go API | State between calls |
| --- | --- | --- |
| Visit the whole cache | Unfiltered key, entry or value iteration | Opaque page cookie for that traversal |
| Consume filtered rows in bounded batches | `StreamEntryPages` and the key and value variants | One query stream, split by the client |
| Continue in global order between gRPC requests | [NewOrderedPages](#ordered-grpc-pages) | A forward cursor on a dedicated CacheService 3 stream |
| Jump to page N, go forward or back | `NewEntryPager`, `NewKeyPager`, `NewValuePager` | Frozen query, page number and end state, plus a cache binding and filter cookie on Extend |

For a single filtered traversal, prefer the stream. Treat a terminal error as
an incomplete result even after receiving earlier batches. Numbered paging over gRPC
requires a proxy with the [sorted query](https://github.com/oracle/coherence/issues/228)
and [LimitFilter](https://github.com/oracle/coherence/issues/248) fixes. The
Go integration test checks the helper and the verified Netty implementation
before exercising those calls. Check the actual deployment on every route.

## Ordered gRPC pages

By default the cursor uses CacheService 3. With
[guarded operations](cache-capabilities.md) it requires CacheService 4 and
checks the owners on the cursor stream before each open, continuation and
explicit replay.

Use `NewOrderedPages` when you need to stop between requests and continue
in server order. The server remembers the last rank and key, so deleting
the last row of one page does not remove the starting point for the next.
Each fetch examines current data. Changing a rank can move a row across
that boundary and cause a skip or repeat. Traversal is forward only and
weakly consistent.

For example, given a `NamedMap[string, int32]` called `totals`, read the
highest positive totals first.

```go
pages, err := coherence.NewOrderedPages(totals,
    filters.Greater(extractors.Identity[int32](), int32(0)),
    coherence.OrderedPageOptions{
        Target: coherence.OrderByValue, Descending: true, PageSize: 50,
    })
if err != nil {
    return err
}
defer pages.Close(ctx)
for {
    rows, err := pages.Next(ctx)
    if err != nil {
        return err
    }
    if len(rows) == 0 {
        break
    }
    for _, row := range rows {
        fmt.Println(row.Key, *row.Value)
    }
}
```

* All three targets return entries. A stored null has a nil value pointer.
  `OrderByKey` and `OrderByValue` default to natural Java ordering, with
  nulls first ascending. Supply one optional `coherence.OrderBy` comparator.
  `OrderByEntry` requires a comparator. For example,
  `coherence.OrderBy(extractors.By(extractors.Identity[string]()))`
  uses Java entry comparison on string values. The server breaks equal
  ranks by ascending storage binary key even in descending order.
  The order of decoded keys may differ.
* The constructor freezes the controls. The encoded definition must fit
  64 KiB. Set `PageSize` to 1–1,000. `ByteLimit` bounds the encoded page
  including metadata from 256 bytes to 1 MiB (default 1 MiB). A short
  page can have a successor. One row too large to fit fails the fetch.
  `Timeout` bounds each server selection in whole milliseconds from 1 ms
  to 30 s (default 10 s). The caller's context or session request timeout
  bounds each call.
* The first `Next` opens a dedicated gRPC v1 stream, negotiates CacheService
  3 and ensures the cache on that stream. Go checks each page and its matching
  completion before returning rows. One fetch can be active at a time.
  `Replay(ctx)` explicitly asks the same server stream for the last nonfinal
  page and checks the exact encoded response. A subsequent fetch replaces
  that replay window. Replay does not extend the server's 120-second lifetime.
* Exhaustion releases the server query. Call `Close` when stopping early.
  An active close cancels the RPC. A failed or canceled fetch, a connection
  gap, cache release, destruction or observed truncation ends the cursor.
  A successful local truncate invalidates it even before the notification.
  Start a fresh query explicitly if needed. Go never resumes on a new connection.

Verify the serving proxy and **every storage owner**. The
[Java #265 snapshots](https://github.com/oracle/coherence/issues/265#issuecomment-8291907999)
are CE 26.1 build 76, CE 26.10 build 81 and main build 102. These are
development builds. Check the actual deployment before using this API.
gRPC v0, native Extend and older negotiations return
`coherence.ErrUnsupportedOperation` via `errors.Is`. A capable proxy can
still refuse a fetch. Earlier builds can mask the reason under safe error
disclosure. [Java #280](https://github.com/oracle/coherence/issues/280#issuecomment-8298433954)
preserves the two owner refusal messages. Handle the failure independently
of the text. No capability guard or fallback query is implied.

## Native Extend pages

Use the existing pagers on an Extend POF session. For example, given a
`NamedMap[string, int64]` named `totals`, fetch the highest values first.

```go
pages, err := coherence.NewEntryPager(totals, nil, 20,
    coherence.OrderBy(extractors.Inverse[int64]()))
if err != nil {
    return err
}
first, err := pages.Next(ctx)
if err != nil {
    return err
}
third, err := pages.Page(ctx, 2)
if err != nil {
    return err
}
second, err := pages.Previous(ctx)
```

Each call requesting data sends one Query 41 with a LimitFilter. The
[Go and Java tests](../coherence/internal/extend/pages_live_test.go)
use pass-through POF on CE 14.1.1-0-29, 14.1.2-0-10, 15.1.1-0-6 and 26.10
(NamedCache 10 through 13). Use an ordinary filter or nil. Query-only
restrictions such as `InKeySet` cannot be nested inside a LimitFilter.

* Without an order, the server selects the page. Go retains the validated
  member and skip counts from the filter cookie. Key pages request keys only.
* Entry and value pages support natural ascending `extractors.Safe[V](true)`
  (nulls first) and descending `extractors.Inverse[V]()` (nulls last) for
  `int16`, `int32`, `int64`, `bool` and `string`. Storage uses the comparator
  to select candidates. Like Java RemoteNamedCache, Go stably sorts **all**
  returned candidates together, then takes the requested slice once.
  Equal ranks keep their encounter order within that response. A later
  response can choose different keys at a tie boundary.
* Other comparators return `ErrUnsupportedOperation`. In particular, an
  ascending nulls-last selection can omit a required candidate on stock
  servers. Sorting the remaining rows cannot recover it. For explicit
  bounded local ordering use `QueryEntriesBy` or `QueryEntriesOrdered`.
* A page must fit one 16 MiB response and 1,048,576 rows. Ordered pages
  can require the whole prefix through the end of the requested page.
  Its requested length is subject to the same row limit. Deep jumps may
  therefore be expensive or fail even with a small page size.

The qualified profile returns null top and bottom anchors. Go rejects
non-null anchors, an ordinary transfer cookie or inconsistent returned
filter state. Only a complete, decoded page commits the new position.
Cancellation or failure returns no partial page. After connection loss,
channel replacement or observed truncate, use `Page(ctx, 0)` to restart
on a live handle. Release or destruction requires reacquisition and a new
pager. There is no automatic retry, durable cursor or snapshot.

## What the proxy returns

The Extend [C++ query loop](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L1425-L1474)
and [.NET query loop](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteNamedCache.cs#L2056-L2112)
send the filter cookie and copy top anchor, bottom anchor and filter cookie
from the partial response. An ordinary partial-result cookie has a separate
role.

* On gRPC v0, `NextEntrySetPage` and `NextKeySetPage` take a `PageRequest`
  with a cookie. The first streamed item carries the next cookie. Filtered
  `EntrySet`, `KeySet` and `Values` stream the requested rows without
  returning a modified filter. See the [messages](../proto/messages.pb.go)
  and [RPC definitions](../proto/services_grpc.pb.go).
* On v1, `PageOfEntries` and `PageOfKeys` use a cookie for unfiltered
  iteration. Ordinary filtered queries use [QueryRequest](../proto/v1/cache_service_messages_v1.pb.go)
  with filter and optional comparator. Neither the result rows nor the
  matching terminal response return anchors or a filter cookie.

[QueryPager](../coherence/query_pager.go) sends a fresh LimitFilter with
zero-based page and size. POF type 78 carries null anchors. JSON omits
them. Only a successful page updates the local position. A short page
ends forward iteration until an explicit `Page` or `Previous` call.

With page size two and ranks 10, 20, 30, 40, the first call returns 10
and 20. Inserting 5 before the next call moves 20 onto the second page.
Deleting preceding rows can skip a rank. Equal ranks can also change order.
The [live test](../test/pof/query_pager_live_test.go) checks these shifts
separately from ties, exact key/value associations and terminal behavior.
Applications needing repeatable navigation must control concurrent writes
and ordering or use a service providing an explicit snapshot contract.

## What the comparator compares

For gRPC streams and numbered pagers, use `OrderBy` on entry or value queries to order by values, including
properties extracted from the value. Key pages have no comparator. A key
predicate restricts membership and does not define sort order.

On published CE 27.01 build 86, a Go probe supplied Java EntryComparator
in value, key and entry modes, each with an inverse delegate. All 24
requests failed across v0/v1, JSON/POF and both stores. V0 returned
Internal and v1 returned a correlated error. Neither error identified the
underlying exception. In the published Java sources both sorted proxy paths
call `cache.entrySet(filter, comparator)`. QueryMap specifies a value
comparator. EntryComparator casts its arguments to Map.Entry even in
value mode. Feeding it into a value-comparator slot is unsafe.

Use the separate [ordered gRPC pages](#ordered-grpc-pages) contract for
entry-aware ordering and forward continuation. Inferring
anchors from the last value loses information for ties. Sorting each page
locally would not order the complete result.

## Pausing a consumer

A v1 query may call another cache operation on the same session while
iterating. Each request can queue up to 16,384 unread rows and 16 MiB of
encoded cache responses. At capacity the receiver allows up to 100 ms
to drain a batch (up to 256 rows and enough bytes for the incoming
response). A stalled consumer can delay other responses by that interval.
If the batch cannot drain in time, the client ends that request with
`ErrCacheStreamOverflow` after the accepted rows. Other requests and
listener acknowledgements continue. Consume results promptly or use
smaller server pages for slow processing. Cancel the context when abandoning
a channel. Breaking out of a range over a query iterator cancels it for you.

A failed processor stream can have partial effects. The client never
replays it automatically.


For unfiltered paging the page reader hands off one response at a time.
There is no second queue of page rows or detached page batch. The v1 limit
above applies to the inbox, including the page header until it is read.
The current cookie, a response in delivery and the caller's decoded row
are separate from that queue. Legacy channels can hold one more decoded
row. The limits cover encoded responses, not the heap size of decoded Go
objects. On v0, each page has its own flow-controlled RPC. A slow reader
can delay that RPC until its deadline. On either protocol a failed page
ends the scan, even if it supplied a continuation cookie.

## Restricting a stream to known keys

An outer `filters.InKeySet` restricts keys, entries and values. An empty
set completes locally after validation. Missing or nonmatching keys need
no reply. A repeated or unrequested key ends the stream with an error
before that row is exposed. Earlier valid rows remain visible.

For JSON, the client derives this selection from the final encoded
`InKeySetFilter`, including one emitted by an application marshaler. It
normalizes string escapes while preserving numeric tokens and object field
order, without marshaling the filter or its keys again. Duplicate identities
and malformed selector operands fail locally. Known key, association and
partition selectors are valid only at a query root; they cannot act as
entry guards, nested predicates, listener predicates or public aggregate
filters. Unknown application filter classes remain opaque.

This reply check does not change request bytes or undo Java materialization.
For example, the qualified Java JSON serializer reads a single escaped
Unicode character such as `"\u0061"` as `Character`, while `"a"` is a
`String`; they are different stored keys. The escaped multi-character
string `"\u0061lpha"` remains the string `"alpha"`. Use the serializer's
intended representation, and retain typed POF keys when Java key types
must remain distinct.

Restricted value queries request entries and discard keys after validation.
This keeps distinct entries with equal values or mapped nulls. The client
tracks only the requested identities. Ordinary unrestricted queries and
v0 partition de-duplication keep their existing behavior.

The [filtered continuation proposal](filtered-continuation-proposal.md)
records the upstream response-state, ordering and lifecycle contracts needed
before adding anchored navigation. It does not change these supported APIs.
