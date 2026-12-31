# Proposal: filtered continuation and explicit query ordering

Status: a contract proposal for [Go #420](https://github.com/oracle/coherence-go-client/issues/420). No request, capability, token or public client API described as proposed below exists because of this document. Java protocol and service review, an implementation and published interoperability evidence are required before client support can be claimed.

## Current behavior and the gap

| Operation | Current contract | Remaining requirement |
| --- | --- | --- |
| Unfiltered iteration | v0 page RPCs and v1 PageOfEntries/PageOfKeys carry an opaque continuation cookie. | Keep this independent of filtered continuation. |
| Filtered streams | One query returns rows until its terminal result; client page helpers split that stream. | No resumable filtered state is returned. |
| Numbered filtered pages | A new LimitFilter carries the page number, page size and frozen predicate. | Calls re-evaluate offsets; concurrent inserts/deletes can repeat or skip rows. |
| Server ordering | The existing comparator slot supports value ordering. | An explicit key/entry target and total tie ordering need a server contract. |
| Complete-query local ordering | Go stages a bounded complete result, then sorts detached entries, with serialized key bytes breaking ties. | This is neither a remote cursor nor a snapshot. |

The C++ and .NET Extend query loops copy the returned LimitFilter's top anchor, bottom anchor and filter cookie. They treat the ordinary partial-response cookie separately. This establishes a concrete remote comparison; it does not establish snapshot isolation. See the pinned [C++ loop](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L1424) and [.NET loop](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteNamedCache.cs#L2054).

In the inspected CE90 schemas, filtered QueryRequest contains only filter and comparator. Query replies contain rows and a terminal outcome, with no returned LimitFilter, anchors or filter cookie. The existing [Go pager](../coherence/query_pager.go#L61) intentionally sends null POF anchors or omits JSON anchors. The [paging guide](query-paging.md) and [complete-query ordering guide](ordered-query.md) remain the supported behavior. Numbered paging still requires deployed [#228](https://github.com/oracle/coherence/issues/228) and [#248](https://github.com/oracle/coherence/issues/248) fixes; this proposal neither relaxes that qualification nor turns their offsets into anchors.

## Proposed minimum contract

Negotiate a new filtered-continuation capability independently of existing query, unfiltered cookie and CacheService 2 maintained-aggregation support. Negotiation must establish the service semantics on the route actually used, including required storage-owner support. A proxy's version label or successful CacheService initialization is insufficient. A changed route must either accept the same capability and resource identity or reject the continuation explicitly; clients do not silently restart or fall back to offsets.

The first request freezes the cache incarnation, serializer, predicate, result kind, ordering definition, direction and requested positive row/encoded-byte limits. It selects a declared consistency mode. Subsequent requests provide only the server-issued continuation and limits permitted by its contract. A continuation must be bound to those frozen inputs and the caller's access context; reusing it against another cache incarnation, format or query is an error. The wire design and field numbers remain a Java protocol decision.

The response needs these distinct facts:

- Detached row data with explicit key identity and value presence where applicable. Equal values remain separate rows; mapped null is present data.
- A page ordinal or equivalent correlation value, the applied limits and an explicit end-of-traversal indication. A short or empty page alone must not mean that the traversal is finished.
- An opaque next continuation, and an opaque previous continuation only if reverse traversal is separately supported. Clients must not reconstruct either from the last decoded value, an offset or local key bytes.
- The continuation's lifetime and route/cache binding, including whether it can survive a proxy failover. A server-held cursor also needs explicit release plus bounded automatic expiry.
- A matching successful terminal outcome. Row data and candidate continuation remain provisional until that terminal; a page error discards the staged page and does not advance client navigation.

The minimum consistency mode should be explicitly weak: on a quiescent cache, traversal has deterministic order and visits each matching entry once; concurrent updates, insertion, deletion, expiry or predicate changes may cause rows to be missed or encountered again. Document those cases. A snapshot mode is a separate capability requiring a stable read version and a defined retention/resource budget. A token or anchor by itself must never be described as a snapshot.

A continuation must either be reusable for the same next-page operation without consuming hidden state, or the service must provide a stable operation identifier and authoritative status/result lookup. This choice must be settled before implementation; otherwise a lost terminal reply makes navigation position unknowable. Clients must not automatically replay an ambiguous page request. A fresh scan is an explicit caller action, with a new consistency interval.

## Proposed ordering contract

Name the comparison input explicitly: value, key or entry. Value ordering preserves the existing comparator meaning. Key ordering receives the key. Entry ordering receives a documented key/value context, including present-null values. Supplying EntryComparator to the current value-comparator slot is not an implementation of entry ordering.

For the new capability, require a total order by combining the requested comparison with a deterministic server-owned key-identity tie-breaker. The tie-breaker must distinguish all distinct stored keys, remain stable during that traversal and have the same direction rule on every page. Recommend ascending key identity for equal ranks in either primary direction, matching the existing Go local-ordering convention. The server's identity need not be exposed or reproducible from JSON conversion; it belongs inside the opaque continuation. Specify scalar numeric, null, NaN, signed-zero and string comparison semantics for any built-in ordering. Opaque application comparators keep their declared server semantics and must satisfy the required ordering contract.

Serializing two distinct stored keys to the same client representation cannot produce a lossless typed entry API. Qualification must either preserve the original distinct representations or report an explicit unsupported/lossy result. No client token validation can restore POF Integer/Long width already erased by conversion to JSON.

## Client lifecycle and bounded delivery

Expose continuation navigation separately from the existing numbered pager. Permit one active fetch per cursor. Freeze serialized controls once; preserve both row and encoded-byte limits, one fetch deadline and a bounded number of staged rows. Account for transport inboxes as well as the page staging area. The limits cover encoded payloads; decoded application objects can require additional memory.

Fetch another page only on consumer demand and only after the previous page's clean terminal. Cancellation discards unread rows and provisional continuation, stops any queued next fetch, and affects only this request. Release server state when possible; an interrupted release remains unresolved locally and server expiry bounds resource retention. A malformed page, wrong query/cache identity, repeated row identity within a page or terminal failure returns an error rather than synthetic completion. It does not establish rollback of unrelated writes.

## Acceptance before implementation is advertised

1. Pin the new protocol/service capability and exact deployed implementation. An old proxy, incapable owner, changed route and unsupported direction each fail explicitly without fallback.
2. On an unchanged dataset, test empty results, full/short pages, multiple equal ranks, nulls, both directions if offered, and exact key/value association. The whole traversal must match an independent complete-query witness.
3. Exercise changes before and after each boundary: insertion, expiry, deletion, rank update and predicate membership change. Assert the declared weak or snapshot contract rather than assuming a frozen dataset.
4. Reject changed query/format/cache incarnation and expired or malformed continuation; demonstrate bounded resource release. Cover cache destroy/recreate and proxy replacement.
5. Inject row failure, missing/wrong terminal, cancellation, delayed reply and lost terminal. No page or new navigation state becomes visible before completion; sibling cache calls and listeners continue.
6. Qualify Go, Python and JS with the same immutable Java controls on each supported protocol, serializer and storage combination. Do not replace complete-result ordering with a sort performed separately on each page.

Java review must settle continuation replay/status semantics, tie identity, reverse traversal and failover scope. Those are implementation gates, not implicit client defaults. #420 remains an upstream implementation prerequisite after this proposal is reviewed.

## Evidence baseline

Local source readback matched Go `a37868bee28bdabd45ded598923a9f1bc1a92a54`, C++ `7e496a1f9b077fd79966e16470776262f3fd12f8` and .NET `4fc55aab3a87d8834cd73310e4d26e258a1ded8e`. Relevant Go code: [QueryPager](../coherence/query_pager.go#L112), [QueryEntriesOrdered](../coherence/ordered_query.go#L33), [QueryRequest](../proto/v1/cache_service_messages_v1.pb.go#L1241), [v0 page RPCs](../proto/services_grpc.pb.go#L355).

The retained published CE90 `coherence-grpc-27.01-20261231.011330-90-sources.jar` has SHA-256 `d9c01151bc2d11ed17e71a9ed10de4871bb3b40196a0724d10598cdf4e4310c4`. Its `cache_service_messages_v1.proto` defines existing unfiltered page requests at lines 111–128 and QueryRequest at 356–361; `messages.proto` defines PageRequest/EntryResult at 244–263. This inventory is source evidence for that publication, not a claim that later deployments cannot add capabilities. No server or interoperability test was run for this proposal.
