# Go POF conformance checks

The native codec tests use the [shared Java fixture pack](https://github.com/oracle/coherence/issues/216).
The pinned [S1 1.1.0 manifest](https://github.com/oracle/coherence/blob/a2163b9e3d960a980196788d77a8d71c0c643625/prj/test/functional/grpc-client-tck/fixtures/pof/manifest.json)
comes from [oracle/coherence#225](https://github.com/oracle/coherence/issues/225).
Its SHA-256 is `dfff94c06b9dc453cb5e7ffbdc80435aeb95841a749d1aa83bb58c6ebdda3c19`.

Sessions default to JSON. Select native POF with `coherence.WithFormat("pof")`.
Pass `coherence.WithPOFRegistry(&registry)` to snapshot the application types
registered with `pof.Register`, `pof.RegisterEvolvable` or `pof.RegisterPortable`. See the
[fixed Account mapping](driver/main.go) and [two-session evolution test](evolution_test.go).

## Operation matrix

The [split-member checks](#reproducing-the-split-member-checks) cover v0
and v1 clients on CE 14.1.2-0-10, 15.1.1-0-6, 26.1.0-0-0, 26.10 and
27.01-SNAPSHOT (local reference build 66). The CI artifacts identify the
exact image and core JAR for each run. CE 14.1.1 has no gRPC proxy in the
stock image and receives startup coverage only.

| Operation in a POF session | v0 | v1 | What to expect |
| --- | --- | --- | --- |
| Map and cache [CRUD, conditional and bulk writes](routing_test.go) | Yes | Yes | Read previous values and check each streamed row for errors. |
| [Key, entry and value pages](routing_test.go) | Yes | Yes | Decode keys and values using the session registry. Typed zero is a value. |
| [Single-entry expiry](expiry_test.go) | Yes | Yes | NamedCache `WithExpiry` sets the default for `Put`. `PutWithExpiry` overrides it. |
| [Bulk and conditional expiry](expiry_test.go) | Yes | Nonzero requires [verified proxy](../../docs/extend-migration.md#enabling-verified-v1-expiry) | `PutAllWithExpiry` applies one TTL to the batch. `PutIfAbsentWithExpiry` sets it on insertion only. |
| [External frames](binary_test.go) | Yes | Yes | Use `pof.RawValue` for values with typed keys. CRUD and bulk operations preserve POF frames on compatible storage. |
| [Portable values](evolution_test.go) | Yes | Yes | Use a fixed or evolvable schema. Use only [stable keys](#cache-keys). |
| [Queries, indexes and extraction](controls_live_test.go) | Subset | Subset | See [POF controls](#pof-controls). The result type must match Java's boxed width. |
| [Numeric aggregation](#pof-aggregations) | Yes | Yes | Choose signed Long, floating-point Double, decimal or comparator-based operations. |
| [Entry processors](#pof-entry-processors) | Subset | Subset | Use registered Versionable types for optimistic updates. |
| [Vectors and similarity search](#pof-vector-search) | Subset | Subset | Requires CE AI classes. Use a single property path or identity extractor. |
| [Ordered entry and value queries](#streaming-queries-and-server-side-ordering) | Yes | Yes | For both stores use a proxy with the [sorting fix](https://github.com/oracle/coherence/issues/228), verified on published build 69. |
| [Key and filter events](account_example_test.go) | Yes | Yes | Await registration and the actual event. The server may convert full values. |
| [Bounded near-cache invalidation](near_pof_live_test.go) | Yes | Yes | Select `ListenAllInvalidate`, [`ListenPresent` or `ListenAuto`](near_present_live_test.go) and a positive entry or byte budget. |
| [Independent near-cache readers](near_readers_live_test.go) | Yes | Yes | Open typed and encoded readers on the same source. Each owns its entries and statistics. |
| [Near-cache refresh](#pof-near-cache-configuration) | Yes | Yes | `ListenAll` refreshes existing residents from original full events. |
| [Portable queues, paged queues and deques](#portable-messaging) | No | Opt-in | Add `WithPOFMessaging()`. Cache-only POF sessions retain the [unsupported error](negotiation_test.go). |
| [Portable publishers and simple subscribers](#portable-messaging) | No | Opt-in | Requires TopicService. CE 14.1.2-0-10 has no such service. |

The format is session-wide. The client never retries an operation with JSON
after a POF error. Use `errors.Is` to check unsupported operations. A proxy
accepting the format does not validate the schema. The [wrong-registry
test](fixture_test.go) negotiates POF and then fails to read a Java Long as
a string.

### Sharing an Account across Java and Go

1. Agree on the type ID and property indexes before deploying readers.
   The fixture uses 10002 for Account. The [Java class][account-class]
   extends `AbstractEvolvable` and implements `EvolvablePortableObject`.
   Version 1 has owner (String, index 0) and balance (long, index 1).
   Version 2 appends currency (String, index 2).
2. Put the class on each member's classpath and include this mapping in
   the proxy and storage members' [POF configuration][account-config].
   Keep the standard `coherence-pof-config.xml` include. The Java
   storage control also requires a Java-serializable class.

   ```xml
   <user-type>
       <type-id>10002</type-id>
       <class-name>grpc.client.interop.conversion.Account</class-name>
   </user-type>
   ```

3. Register the matching [Go reader and writer](evolution_test.go) before
   creating a session. For v2, call `pof.RegisterEvolvable` with type ID
   10002, version 2 and last known index 2. Use `int64` for balance and
   `*string` for currency. After checking the registration error, pass
   `coherence.WithFormat("pof")` and `coherence.WithPOFRegistry(&registry)`
   to `coherence.NewSession` with your connection options.
4. Deploy readers that tolerate missing currency and preserve unknown
   properties before enabling v2 writers. Replace sessions to pick up a new
   registry. The [round trip](evolution_test.go) edits balance through a v1
   reader and verifies v2 still sees EUR. Keep existing property indexes
   and types unchanged. Switching the client format does not migrate
   existing cache contents.

Run the [CI command below](#reproducing-the-split-member-checks) to exercise
[the Go client](account_example_test.go) and [the Java peer](KeyPeer.java).
Java writes Ada with balance 42 and currency EUR. Go queries balances above
40, registers a key listener and observes Java's update from 42 to 43. Go
then writes 44 and Java verifies it with a filtered query. The same test runs
against POF and Java storage. Java storage requires conversion even when the
client uses POF.

[account-class]: https://github.com/oracle/coherence/blob/a2163b9e3d960a980196788d77a8d71c0c643625/prj/test/functional/grpc-client-tck/src/main/java/grpc/client/interop/conversion/Account.java
[account-config]: https://github.com/oracle/coherence/blob/a2163b9e3d960a980196788d77a8d71c0c643625/prj/test/functional/grpc-client-tck/src/main/resources/grpc/client/interop/conversion/pof-config.xml

### Server compatibility notes

* [Bulk expiry](https://github.com/oracle/coherence/issues/234) can store
  null for every key despite a successful v1 request. This was reproduced
  on CE 26.10 build 123790 and 27.01 build 66 with JSON and POF clients.
  Affected v1 proxies also [ignore conditional expiry](https://github.com/oracle/coherence/issues/235).
  Published 27.01 builds 68 and 82 passed both fixes. The negotiated version alone
  cannot distinguish earlier builds of the same snapshot. By default a nonzero v1 TTL
  fails before writing with `ErrBulkExpiryUnsupported` or
  `ErrConditionalExpiryUnsupported` (use `errors.Is`). Single `PutWithExpiry`
  remains available. For independently qualified deployments see
  [verified v1 expiry](../../docs/extend-migration.md#enabling-verified-v1-expiry).
  The split fixture checks the proxy class digest before testing opt-in.
  On either protocol use whole milliseconds up to 2147483647 or
  `coherence.ExpiryNever` (−1 ms). Zero on either protocol uses normal
  `PutAll` or `PutIfAbsent` behavior. Neither method inherits `WithExpiry`.
* [Full key listener delivery](https://github.com/oracle/coherence/issues/227)
  can invoke application codecs on older v0 proxies. Published build 66
  includes that fix. Its scope excludes filtered predicates and sorting.
* [JSON array conversion](https://github.com/oracle/coherence/issues/233)
  affects JSON clients using POF storage. On CE 26.10 build 123790 an
  array such as `[1,2]` can become a Java `ImmutableArrayList$ListView`.
  Full events can be lost despite successful registration. Peer checks
  also found read errors and omitted v0 bulk rows on that build and
  27.01 build 66. A missed event can leave a stale near-cache entry.
  The Java storage control worked. Check the server build before relying
  on this mixed-format path.

## Supported subset

Both v0 and v1 support map and cache CRUD, conditional and bulk operations,
paged iteration, filtered queries, key and filter listeners, and the
[server controls below](#pof-controls).
Session creation negotiates v1 and uses v0 only when the v1 service or method
is missing. A rejected format, malformed handshake or unavailable endpoint
returns an error for either format. Set `WithReadyTimeout` to wait for the
channel before initialization. Changing the copy returned by `GetOptions`
cannot change the format. Reconnect uses the original protocol, format and
registry. A v1 session closes if the replacement proxy lacks the v1 service.
Failed listener restores restart the affected stream with backoff
from 100 ms up to 5 s. The client only resumes delivery after the last
acknowledgement. A new attempt discards partial subscriptions and their
queued events. No server event replay is assumed.

* [Built-in values](#pof-value-types) include booleans, UTF-8 strings,
  boxed numbers, arrays, lists and maps. Go `int` maps to Java Integer and
  fails outside the signed 32-bit range. Use `int64` for Java Long.
* Register application structs using application type IDs of at least 1000,
  nonnegative versions and increasing property indexes. Missing properties
  read as their zero value. Ordinary registrations reject newer data versions.
  Keep property indexes and wire types stable across Go renames and reordering.
  Use explicit calendar types for POF date and time fields. Map other
  application-specific values to types agreed with the Java reader.
* A raw root is limited to 16 MiB, 65,536 items and 64 levels. The transport
  may impose lower limits. Typed reads return nil for both missing bytes
  and POF null. Use `pof.RawValue` to preserve a present null frame.
* Registered values can nest in lists, maps and other portable records.
  Reference graphs and general Go map encodings are outside this subset.
  See [portable messaging](#portable-messaging) for v1 queues and topics.

## POF controls

A POF session uses built-in Java type IDs and indexed properties for these
operations. Unknown controls, including unsupported children of a supported
control, return `pof.ErrUnsupported` before sending the operation. A JSON
class alias cannot register a POF control. Use `errors.Is` to check the error.

| Package | Supported constructors | Remaining constructors and compositions |
| --- | --- | --- |
| Filters | `Always`, `Never`, `Present`, `Equal`, `NotEqual`, `Greater`, `GreaterEqual`, `Less`, `LessEqual`, `Between` (inclusive), `BetweenExclusive`, `BetweenWithBounds`, `IsNil`, `IsNotNil`, `In`, `Contains`, `ContainsAll`, `ContainsAny`, `Like`, `LikeWithEscape`, `Regex`, `All`, `Any`, `And`, `Or`, `Xor`, `Not`, `InKeySet`, `AssociatedWith` and `InPartitions` (outermost query only), `NewEventFilter`, `NewEventFilterFromFilter`, `NewEventFilterFromMask` | — |
| Extractors | `Identity`, `Universal`, `Chained`, `Extract`, `Multi`, `Compare`, [`Key`, `Pof`, `MultiOf`, `Chain`](#key-extraction-and-pof-paths), `BinaryQuantIndex` (indexes only) | Parameterized extractors, HNSW |
| Comparators | `Safe` (natural order), `By`, `SafeWith`, `Inverse`, `ChainedComparator`, `ExtractorComparator`, `NewSafeComparator` | Custom comparators |
| Processors | `Extractor`, `ExtractWith`, `ConditionalPut`, `ConditionalPutReturning`, `ConditionalPutAll`, `ConditionalRemove`, `Increment`, `IncrementWith`, `Multiply`, `MultiplyWith`, `Nop`, `Preload`, `Touch`, `Update`, [`NewPofUpdater`](#key-extraction-and-pof-paths), `VersionedPut`, `VersionedPutAll`, `When`, `AndThen` | `InvokeAccessor`, `InvokeMutator`, scripts |
| Aggregators | `Count`, `Average`, `Sum`, `Min`, `Max`, `Distinct`, `TopN`, `TopValues`, `TopValuesBy`, `GroupBy`, `GroupByWhen`, `GroupByMulti`, `Priority`, `Reduce`, `Reducer`, `Composite`, `SimilaritySearch`, `QueryRecorder`, `Record` | `AndThen`, scripts |

Use built-in values for comparison operands. Match the Java numeric width,
including for zero. Only `Count` widens its Java Integer result to the Go
API's `int64`. For example, the S2 Account balance is a Java Long.

```go
balance := extractors.Extract[int64]("balance")
n, err := coherence.AggregateFilter(ctx, cache, filters.Greater(balance, 60), aggregators.Count())
```

The same `Contains`, `ContainsAll` and `ContainsAny` builders query Java
collections and object arrays. Pass the individual comparison values as
arguments. For example, `filters.ContainsAny[any](extractors.Identity[any](),
int32(0), int64(1))` matches a Java Integer zero or a Long one. An empty
operand list matches every collection for `ContainsAll` and none for
`ContainsAny`.

`Like` uses no escape character, so the pattern `"0%"` matches `"012"`.
`LikeWithEscape` takes a single Go rune that fits in a non-surrogate Java
char. Zero disables escaping. With the digit `'0'` as the escape character,
`"0%"` matches only a literal percent sign. `Regex` takes a Java pattern
string. The server evaluates patterns. Arbitrary Go callbacks, Java
PredicateFilter and UniversalExtractor arguments have no POF binding.

```go
owner := extractors.Extract[string]("owner")
match := filters.LikeWithEscape(owner, "Ada!_%", '!', true) // literal underscore
fields := extractors.Multi("owner,balance")
query := match.And(filters.Contains[any](fields, int64(42)))
keys := cache.KeySetFilter(ctx, query)
```

Use `processors.ExtractWith(fields)` with a `[]any` result to project the
properties in order. The wire extractor contains an array of child controls.
The result is a collection that preserves each value's numeric width and
nulls. A missing key returns a nil element per property. An unknown property
on an existing Account returns a server error.

The [44 supplemental controls](testdata/controls.hex) are independent of S1.
[ControlFixtures.java](https://github.com/oracle/coherence-py-client/blob/856ba6e3e539728f79b95ab38f6fba5acd7363d8/tests/fixtures/pof/ControlFixtures.java)
generates each frame and reads it back in Java. To reproduce the file with
JDK 21, use `java -cp "$(cat "$work/cp")" ControlFixtures.java > controls.hex`
with the CE classpath below. [The offline test](controls_test.go) verifies
SHA-256 `5c47e24004e43becf5e939018888e98d4de5cf07ca5077c0f5da436244115be9`
and compares every frame with the Go constructors.

The [18 query frames](testdata/query.hex) come from
[QueryFixtures.java](https://github.com/oracle/coherence-py-client/blob/42dd7883e53234c5b60bf84bddb325009a31e0de/tests/fixtures/pof/QueryFixtures.java).
Reproduce them with `java -cp "$(cat "$work/cp")" QueryFixtures.java > query.hex`.
[Request checks](query_controls_test.go) verify SHA-256
`ec1006fe5dc1425f7457ea040085799e07d99cdbef852485fd765926b442f746`,
compare v0 and v1 query, index and processor fields, and decode a Java projection.
[Live checks](query_controls_live_test.go) use Go collections and arrays
inserted by the Java storage member on both storage formats.

### Paged iteration

Use `coherence.PagedKeys`, `coherence.PagedEntries` or `coherence.PagedValues`
for an unfiltered scan of a map or cache. Iteration starts on the first
read. The client can buffer the current server page while processing a row.
It requests the next page only after the current page finishes successfully
and the loop advances. A stored null yields a nil value pointer. Equal
values from different keys appear separately.

```go
for entry, err := range coherence.PagedEntries(ctx, accounts) {
    if err != nil {
        return err
    }
    if entry.Value == nil {
        fmt.Println("First null at key", entry.Key)
        break
    }
}
```

Break the loop to stop early. With `next, stop := iter.Pull2(seq)`, defer
`stop()` and call both functions from one goroutine. Cancel the context
to interrupt a pending read from another goroutine. Cancellation discards
unread rows and reports the context error. A server or decode error follows
earlier valid rows once and ends the scan. Stage results until exhaustion
if the application requires a complete scan.

One deadline covers readiness and all pages, including time spent processing
rows. Without an explicit deadline the session request timeout applies.
For the channel methods `KeySet`, `EntrySet` and `Values`, drain the channel
or cancel its context when leaving early. Use the streaming queries below
for filtering and ordering.

### Streaming queries and server-side ordering

With either JSON or POF, range over `coherence.StreamKeys`,
`coherence.StreamValues` or `coherence.StreamEntries` on a named map or
cache. A nil filter matches all entries. Each iteration starts one RPC,
with a single deadline covering connection readiness and streaming.
Ordinary values and entries queries preserve every returned row, including duplicates.
A nil value pointer means a stored null. Keys are unordered.

```go
balance := extractors.Extract[int64]("balance")
owner := extractors.Extract[string]("owner")
order := extractors.ChainedComparator(
    extractors.By(balance),
    extractors.Inverse(extractors.By(owner)),
)
predicate := filters.BetweenWithBounds(balance, 10, 50, true, false)
for row, err := range coherence.StreamEntries(ctx, accounts, predicate, coherence.OrderBy(order)) {
    if err != nil {
        return err
    }
    fmt.Println(row.Key, row.Value)
}
```

This selects balances in `[10, 50)` and sorts by balance ascending, then
owner descending. `Between` includes both endpoints and `BetweenExclusive`
excludes both. `By` accepts properties of materialized values, including
dotted paths. Key and binary path extractors need an entry. Use
`extractors.Safe[any](false)` for natural order with nulls last, or
`SafeWith(order, true)` to sort nulls first and delegate other comparisons.
`Inverse[any]()` reverses natural order. Existing `ExtractorComparator` and
channel APIs remain available.

`AddIndexWithComparator` now requests a sorted index. The comparator receives
the extracted value. For the balance property use `extractors.Safe[int64](true)`.
Applying the balance extractor again would ask Java to read a balance from a
Long, which can cause the server to drop the index after acknowledging the request.

A terminal error follows rows already received. Stage results until clean
completion if partial data would be unsafe. View initialization and repair
do this automatically. Breaking a range cancels the RPC on v0 or retires
the individual response route on v1. Cancel the context to discard unread
rows. With channels, drain the results or cancel the context.

The proxy determines order. Older releases affected by
[Java #228](https://github.com/oracle/coherence/issues/228) may ignore
ordering on v1 with POF storage, drop tied rows, or fail property queries
on v0. The client cannot reconstruct omitted rows. The split-member tests
check the proxy JAR for `SortedResultHelper` before asserting extended
signed, null, duplicate and Account ordering. They verify membership on
older v1 POF storage. They never assume an order within a tied rank.

[The wire tests](order_test.go) combine five existing comparator controls
with [nine further comparators](testdata/comparator.hex) and
[five range filters](testdata/between.hex). To regenerate these independent
supplements, use the CE classpath below with the pinned
[ComparatorFixtures.java](https://github.com/oracle/coherence-js-client/blob/efae14cfc366fe8e8cd0bc9081b38365fd058dec/test/pof/ComparatorFixtures.java)
and [BetweenFixtures.java](https://github.com/oracle/coherence-py-client/blob/e6913df9e08d97d747658b97d7145fb405fc33ab/tests/fixtures/pof/BetweenFixtures.java).

```sh
cp=$(cat "$work/cp")
javac -proc:none -cp "$cp" -d "$work" ComparatorFixtures.java BetweenFixtures.java
java -cp "$work:$cp" grpc.client.interop.ComparatorFixtures > comparator.hex
java -cp "$work:$cp" grpc.client.interop.BetweenFixtures > between.hex
```

### Filtered query pages

Use `StreamEntryPages`, `StreamKeyPages` or `StreamValuePages` for a
filtered query when the consumer needs batches of a given size.

```go
f := filters.Greater(extractors.Identity[int32](), 10)
order := coherence.OrderBy(extractors.Safe[int32](true))
for page, err := range coherence.StreamEntryPages(ctx, scores, f, 128, order) {
    if err != nil {
        return err
    }
    for _, entry := range page {
        fmt.Println(entry.Key, entry.Value)
    }
}
```

A positive size limits rows per slice. Each slice belongs to the caller.
The final page may be short. An empty result yields no pages. Check for
a terminal error even after a short page. An ordinary failure follows
successful rows. Cancellation discards an unfinished page. Break or call
the stop function returned by `iter.Pull2` to release the request.

The client groups consecutive rows of one server query under one deadline.
It preserves the received order, including equal values from distinct keys.
The proxy's sorting behavior still applies. A page boundary cannot guarantee
a tie order across separate queries or recover rows omitted by older proxies.

This API provides no restart cookie or random access. The gRPC partition
page operations used by `PagedEntries`, `PagedKeys` and `PagedValues` have
no filter field. Reissuing a Java `LimitFilter` by page number is unreliable
across deployments. For example, an ordered two-row EntrySet probe on
CE 26.10 returned cumulative prefixes over v1 with POF client and storage.
v0 rejected that request. The same ordered example passed on 27.01
snapshot 78. No version check, client sorting or query replay is needed
for a single stream.

### Server-side page navigation

Use `NewEntryPager`, `NewKeyPager` or `NewValuePager` only on proxies with the
[sorted query](https://github.com/oracle/coherence/issues/228) and
[LimitFilter](https://github.com/oracle/coherence/issues/248) fixes. The
[public API test](query_pager_live_test.go) runs on the verified build 82
Netty implementation. The client does not infer capability from a version
string. Older proxies can silently omit results or apply ordering incorrectly.

`Next(ctx)` starts at page zero. `Page(ctx, n)` jumps to a zero-based page,
and `Previous(ctx)` requests the preceding page. After a short or empty
page, Next returns no rows locally. Page can refresh the result or restart
at zero. Each request uses a fresh server query with the original frozen
predicate, optional comparator, page size and offset. No anchor or cookie
is retained. A failed or canceled request discards partial rows and leaves
the position unchanged. Use one request at a time.

There is no cross-request snapshot. Equal ranks can move between pages
and writes or ownership changes can cause omissions or repetitions.
Use a single streamed query for sequential processing. Neither form limits
the work needed for a server sort.

### Queries scoped to a partition

When the service partition count and the target partition IDs are known,
use `filters.InPartitions(aboveTen, 257, 0, 63, 126)` as the outermost
selector for keys, entries or values. The count must match the service.
An empty selection matches nothing. Duplicate and out-of-range IDs fail
locally. On v0, partition-scoped queries retain one row per returned key
and project values from those entries to preserve equal values.

Call `AssociatedWith` last on the filter passed to a keys, entries or values
query. The server selects the anchor's partition even when the anchor has no
mapping. All entries in that partition are candidates for the predicate.

```go
aboveTen := filters.Greater(extractors.Identity[int32](), int32(10))
for key, err := range coherence.StreamKeys(ctx, scores, aboveTen.AssociatedWith("anchor")) {
    if err != nil {
        return err
    }
    fmt.Println(key)
}
```

Use a non-null key appropriate to the serializer. POF uses type 200 with the
predicate at index 0 and the boxed anchor at 1. Integer and Long anchors can
select different partitions. Keep this restriction outside other predicates
and separate from `InKeySet`, event filters, views, processors and aggregations.

Some v0 servers repeat matching keys during associated queries. Go streams the
first row for each encoded key and retains one identity per distinct key until
the query ends. Associated v0 values queries use the entry stream so equal
values belonging to different keys survive. The v1 implementation uses each
native query directly. Both paths propagate terminal errors after earlier rows.

The [live tests](association_test.go) ask Java to select keys inside and
outside the target partition. They check absent and present anchors and
verify the actual primary partition of two custom portable keys. The
[seven Java frames](testdata/association.hex) and [generator](AssociationFixtures.java)
come from [Python #406](https://github.com/oracle/coherence-py-client/tree/804d12d7c35f865241c0ef72d15075650c1c7a7d/tests/fixtures/pof).
Only the temporary test registry adds the two routing types.

### Verifying ordered indexes

[The live test](index_live_test.go) checks natural ordering and a scalar
`Safe` comparator on maps and caches. It exercises Integer identity, Account
balance equality using adjacent Longs above the Integer range, and an owner
range with duplicate values. For POF, a separate JSON session records the
same query on the same cache and scope. The two plans must agree on every
partition mask and cover all 257 partitions in the fixture exactly once.
The comparison checks nested steps and lookup metadata, allowing for
different partial arrival order, elapsed time and index footprint. The
original session manages the index, writes entries and verifies the exact
keys returned by each predicate.

[The recorder checks](../internal/indexcheck/recorder.go) inspect every
partial result before adding the index, after adding it, after updating
a nonmatching entry to match and after removal. EXPLAIN checks index
metadata. TRACE also checks how many candidates the lookup retained.
Each ordered lookup must narrow five keys to three, then four after the
update. With no index, all five keys must reach the next stage. A separate
entry scan can produce the right keys even when an index is ineffective,
so its counts are excluded. Coherence may merge equivalent partial results.

[The standalone tests](../e2e/standalone/index_test.go) also check a real
unordered index. An absent index and an unordered one both report
`ordered=false`. The lookup must name a Simple or Partitioned index only
when one is installed.

### Ordered indexes with two balanced storage members

The [balanced test](balanced.py) follows the
[Python two-member checks](https://github.com/oracle/coherence-py-client/pull/382).
Both JVMs store data and one hosts gRPC. Before creating any test cache,
the members must agree for one second on the primary, backup and ownership
version of all 257 partitions on each service. The primary split must be
128/129 with a distinct backup for every partition. The test rechecks
ownership before inspecting each cache and again at the end.

The [Java peer](IndexMember.java) selects five keys per primary owner.
After Go loads a fresh cache, each member uses a `PartitionedFilter` over
its primary partitions to verify the exact five keys. The Go test checks
EXPLAIN, TRACE and the actual matching keys before and after adding the
index, after updating one entry on each owner in turn, and after removal.
The lookup must retain ten candidates without an index, then six, seven
and eight with the index, then ten again. Indexed lookups must finish
without a residual scan.

CI writes `balanced-v0.jsonl` and `balanced-v1.jsonl`. Each report covers
48 ordered cases and eight unordered balance-equality controls across
both client formats, both storage formats, maps and caches. To run just
these checks with the fixture and classpath described below, use

```sh
for protocol in 0 1; do
  python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" --balanced-only || exit 1
done
```

### Ordered indexes during primary transfer

[The transfer test](index_transfer_test.go) uses the S2 mappings in a fresh
cluster. The first storage JVM hosts gRPC. A second JVM joins the two cache
services only after all four readers have completed an equality and a range
query against retained indexes. They keep checking exact keys during redistribution.
The [Java peer](IndexMember.java) records primary transfer commits. Each
`transfer-v*.jsonl` report counts the client query intervals containing a
commit notification on the same service and host. Each series must span a
commit. The count of individual calls spanning notifications is reported
separately. Client timing cannot locate the query within a server operation.

Both members must agree on all 257 primary and backup assignments and
ownership versions for one second, with 128 and 129 primaries and a distinct
backup for each partition. The test rechecks ownership at the end. It waits
only for each member's **owned** indexes to finish building, then inspects
the index across all its partition maps. Both members use a
`PartitionedFilter` to verify the actual primary keys in each cache against
the distribution predicted by the partitioning strategy.

For each client format and storage format, the test compares four caches of
32 Accounts with the same keys and balances. All use an ordered `Safe`
comparator. The retained index and writes-only controls must narrow the
candidate set to eight equality matches, sixteen range matches and nine
equality matches after an update. After removal, TRACE must show a scan of
all 32 entries yielding exactly the nine updated matches. All cases require
exact query results throughout.

[Java #244](https://github.com/oracle/coherence/issues/244) affects two
histories. Removing the last index or issuing one unindexed equality query
before the join can leave empty partition maps on the original member.
When it reports a partial unscoped index after registration, TRACE must
account for exactly that member's rows in a separate entry scan. The test
derives the expected counts from actual key ownership. A partial index on
owned partitions, a scan on the new member or incorrect keys fails the
check. A residual TRACE scan by itself does not establish how the ordinary
query executed.

The [launcher](transfer.py) checks the origin and SHA-256 of the loaded
`PartitionedCache$TransferControl` class on both JVMs against the selected
core JAR. Only the four affected class hashes shared with
[Python #383](https://github.com/oracle/coherence-py-client/pull/383) and
[JS #245](https://github.com/oracle/coherence-js-client/pull/245) permit
the specific scan above. All other builds require complete indexes. Each
report records the class hash, the hash of the agreed ownership snapshot,
the strict setting and the number of caches showing the known signature.

To run just this investigation, use the `live` and `work` variables from
[the split-member instructions](#reproducing-the-split-member-checks).
Append `--strict-index` or set `GO_INDEX_STRICT=1` when qualifying a server
fix to require complete indexes even on known affected builds.

```sh
for protocol in 0 1; do
  python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" --transfer-only || exit 1
done
```

### Key extraction and POF paths

Use `extractors.Key[string]()` to select a string key or
`extractors.Key(extractors.Extract[string]("tenant"))` to read a property
of the materialized key. Both work with JSON and POF sessions.

For **a POF session and POF storage**, use property indexes from your Java
schema. In the S1 example, field 1 is the ID on the composite key and the
balance on the Account. Both fields are Java Longs. Assume a cache of
registered `Key` and `Account` types and an existing `key`.

```go
balance := extractors.Pof[int64](1)
id := balance.FromKey()
owner := extractors.Pof[string](0)
fields := extractors.MultiOf(id, owner, balance)
row, err := coherence.Invoke[Key, Account, []any](ctx, cache, key, processors.ExtractWith(fields))
if err != nil {
    return err
}
if row != nil {
    fmt.Println(*row) // [9007199254740993 Ada 42]
}

update := processors.NewPofUpdater(1).Update(int64(43))
changed, err := coherence.Invoke[Key, Account, bool](ctx, cache, key, update)
if err != nil {
    return err
}
fmt.Println(changed != nil && *changed)
```

* `FromKey()` returns a separate extractor. `extractors.Key(balance)` has
  the same effect. Each member of `MultiOf` receives the entry. In
  `extractors.Chain[int32](owner, extractors.Extract[int32]("length()"))`
  only the first step can use a key or binary path.
* Supply 1–64 indexes from 0 through 2147483646. For a list of Accounts,
  `extractors.Pof[int64](0, 1)` reads the first balance and
  `processors.NewPofUpdater(0, 1).Update(int64(43))` changes it.
  Match the field's exact type when writing. `Update(nil)` writes an explicit
  null. The processor returns a Boolean indicating whether the entry existed.
* Use `any` to omit the type hint, or specify `int16`, `int32`, `int64`,
  `float32`, `float64`, `bool`, `pof.Octet`, `pof.Binary` or `string`.
  A compact 1 reads as Integer by default and Long with `int64`. A missing
  field reads as null without a hint and zero with `int32`. Extraction
  from a missing entry returns null even with a numeric hint.
* Invalid paths, unsupported hints and binary operations on JSON sessions
  fail locally. The proxy can negotiate POF for a Java-serialized cache.
  Such storage rejects binary paths. Use an ordinary property extractor there.

The [31 frames](testdata/paths.hex) come from
[PathFixtures.java](https://github.com/oracle/coherence-js-client/blob/3580107ffecc5dbe49b16119d1bd92275e1ac099/test/pof/PathFixtures.java).
Reproduce them with `java -cp "$(cat "$work/cp")" PathFixtures.java > paths.hex`.
[Request checks](path_test.go) verify SHA-256
`d37ce5bfa4bd81815dfcf21ca850b33d8d6a5d35e8abcabd1f49aabcce590b09`.
[Live checks](path_live_test.go) compare indexed queries before and after
the update, the stored frame and Java readback, and encoded near-cache eviction.

### POF entry processors

For a cache of Long values, increment one value and return the new Long.

```go
next, err := coherence.Invoke[string, int64, int64](ctx, cache, "a",
    processors.Increment("", int64(1)))
```

An empty property selects the whole number. A single property name selects
a field. Pass `true` as the last argument to `Increment` or `Multiply` to
return the previous number. Use `IncrementWith` or `MultiplyWith` with
`processors.PropertyManipulator{Name: "Score"}` for JavaBean access.
`Update` also supports nested properties such as `nested.score`.

* `ConditionalPutReturning` and `ConditionalRemove(filter, true)` return
  the current value when the condition fails. Use `InvokeAllKeys` with
  explicit keys to reach missing entries for a conditional insert.
* `VersionedPut` and `VersionedPutAll` require `pof.RegisterVersionable`
  and a corresponding Java type implementing `com.tangosol.util.Versionable`.
  The version indicator is part of the application value. POF schema
  evolution is independent. The [live test](processor_live_test.go) uses
  test type 10005 on POF storage and checks stale updates and inserts together.
* `ConditionalPutAll` and `VersionedPutAll` look up a value in the
  processor's embedded map for each selected entry. A successful update
  can return no result row. With `returnCurrent` enabled, a version
  conflict returns the unchanged value for that key. The
  [Binary key regression](processor_live_test.go) reads the stored frames
  independently after every batch, including partial matches and conflicts.
  It covers both cache protocols and both stores for conditional writes,
  and the POF store for versioned writes. These checks are separate from
  [cache PutAll](#qualifying-binary-key-bulk-writes).
* `AndThen` returns ordered results, including nulls. A Java Object[] is a
  `pof.ResultArray` when the result type is `any`. You can also request
  `[]any` explicitly. Use `any` for nullable bulk results. `Touch` returns
  a row with a nil result per key. `Preload` can omit rows.
* Read through the end of the stream and check each row's `Err`. A failed
  operation can leave earlier changes committed. Avoid blind retries.
  On CE 26.10, a v0 bulk increment over mixed numeric and string values
  could return a successful empty stream after a partial update. The
  [scripted tests](processor_test.go) exercise a row followed by a reported
  error on both protocols.

The [21 frames](testdata/processors.hex) include 20 requests and a composite
result. To reproduce them, run the following from the
[pinned Python checkout](https://github.com/oracle/coherence-py-client/tree/22cb3099ddfb419274f14eaa0e8188048c7885dd/tests/fixtures/pof)
with the Coherence classpath in `cp`. The generator loads its test-only
POF configuration relative to that checkout.

```sh
classes=$(mktemp -d)
javac -proc:none -cp "$cp" -d "$classes" tests/fixtures/pof/ProcessorFixtures.java
java -cp "$classes:$cp" grpc.client.interop.ProcessorFixtures > processors.hex
shasum -a 256 processors.hex
```

Expected SHA-256 is `c6344fe1c1ab04111f74588a5f8d3a8fbe1a7762b9556cb03eeeeb6ec16abbe9`.

### Continuous aggregation

The [continuous aggregation suite](continuous_live_test.go) checks
CacheService protocol 2 on its own v1 subchannels. The runner inspects
the deployed message classes to select the expected test outcome.
The client uses the negotiated protocol and the service response.
A v0 or older v1 session must remain usable after rejection.

The positive controls exercise six aggregators on JSON and POF sessions
with both stores. They compare a maintained count to an ordinary query,
verify changes inside and outside the predicate and keep Max registered
while removing Count. A query of the removed definition must fail.
[Scripted controls](continuous_test.go) cover version selection, a frozen
predicate, cancellation, conflicting IDs, duplicate data, rejection
after data and an independent lifecycle event.

The generated cache protobuf uses the published 27.01 build 78
`cache_service_messages_v1.proto` with the Go package option from the
Makefile. This adds operation 29. No service stub or messaging schema
changed.

### Comparison, ranking and compound groups

```go
owner := extractors.Extract[string]("owner")
currency := extractors.Extract[string]("currency")
order := extractors.Compare[int32](owner, currency)
before := filters.Less(order, 0)
lowest := aggregators.TopValuesBy(owner, extractors.Inverse[string](), 3)
names, err := coherence.AggregateFilter(ctx, accounts, before, lowest)
groups, err := coherence.Aggregate(ctx, accounts,
    aggregators.GroupByMulti(aggregators.Count(), owner, currency))
```

* `Compare` runs two extractors on the materialized value. With no
  comparator, Java subtracts numeric operands and the result type must
  match the promoted Java number. For other values, or with an explicit
  comparator, use `int32` and compare the result against zero.
* `TopValuesBy` orders the extracted values with a built-in comparator.
  Equal values occupy separate slots. A positive signed 32-bit limit is
  required. The order of equal-ranked objects is unspecified.
* Each element of `groups.Entries` pairs an ordered `[]any` key with the
  result for that group. A null component keeps its position. POF preserves
  numeric widths and JSON uses `json.Number` for untyped numbers.
  The result has no guaranteed group order. JSON clients querying POF
  storage received serialization or internal errors on CE 14.1.2-0-10,
  15.1.1-0-6, 26.1.0-0-0 and 26.10. This combination passed on 27.01
  build 86. Use POF end to end for these groups on the older deployments.
  Go surfaces server errors without replay.
* The remote query comparator operates on values. The three
  `EntryComparator` vectors in [QueryOptionFixtures](QueryOptionFixtures.java)
  document the Java wire forms. Entry queries with each of those controls
  failed on build 86 for both protocols, formats and stores. Go exposes
  value ordering through `OrderBy` and leaves explicit entry and key
  comparison out of the remote API.

### POF aggregations

Use the same builders with `Aggregate`, `AggregateKeys` and `AggregateFilter`.
For example, to obtain the count and total balance per currency and the
two largest balances from a cache of Accounts, use

```go
balance := extractors.Extract[int64]("balance")
currency := extractors.Extract[string]("currency")
stats := aggregators.Composite(aggregators.Count(), aggregators.Sum(balance))
totals, err := coherence.Aggregate(ctx, cache, aggregators.GroupBy(currency, stats))
if err != nil {
    return err
}
for _, row := range totals.Entries {
    fmt.Println(row.Key, row.Value[0], row.Value[1])
}
highest, err := coherence.Aggregate(ctx, cache, aggregators.TopValues(balance, 2))
```

* With JSON, `Composite` preserves result order and returns a Go `[]any`.
  A count in that list is a `float64`. Arithmetic wrappers decode to `big.Rat`
  (BigDecimal) and `big.Int` (BigInteger) even inside a list or group.
  The single-result signature of `AndThen` cannot represent this list.
  Both serializers reject it locally. Use `Composite` for multiple results.
* With POF, `Composite` preserves result order and Java types. In the example each
  group contains an `int32` and a `pof.Decimal` with the exact unscaled
  integer and scale. Empty input to the composite returns `[int32(0), nil]`.
  Use `Composite` for mixed results because `AndThen` declares a single
  result type. Inside a composite, Java arrays use `pof.ResultArray`,
  collections use `[]any` and maps use `pof.ResultMap`.
* Standalone `Sum` and `Average` return the exact value of the received
  decimal as a `big.Rat`. Java controls rounding. The tested releases return
  1.66666667 for 5/3 and convert Long operands through double for decimal
  sums. Adding 2^60+1 and 2^60 therefore returns 2^61. `Max` returns the
  original Long exactly. Empty numeric aggregations return nil.
* For the integer sum in this example, use
  `coherence.Aggregate(ctx, cache, aggregators.LongSum(balance))`. Its
  result is a `*int64` and retains the unit above 2^61. `LongSum`,
  `LongMin` and `LongMax` use Java `Number.longValue()`. Fractions
  truncate toward zero. A sum outside the signed 64-bit range wraps.
  `DoubleSum`, `DoubleAverage`, `DoubleMin` and `DoubleMax` return
  `*float64` and can round large integers. All seven skip null inputs.
  The supported extractor types are int, int16, int32, int64, float32
  and float64. JSON sessions require the server aliases added by
  [Coherence #264](https://github.com/oracle/coherence/issues/264).
  Long results preserve every bit; Double results preserve signed zero and
  decode Java's quoted `NaN`, `Infinity` and `-Infinity` only at known numeric
  result positions, including nested groups and composites. Empty selections
  return nil. Older servers report their missing-alias error without fallback.
  See [JSON numeric aggregators](../../docs/json-numeric-aggregators.md) for
  qualified publications and arithmetic boundaries.
* `ComparableMin` and `ComparableMax` compare extracted values in both
  JSON and POF. For example,
  `aggregators.ComparableMin(extractors.Identity[string](), extractors.Inverse[string]())`
  selects the last string in natural order. Use a built-in comparator
  on the extracted result. These and the seven Long and Double controls
  are for one-shot aggregation only.
* `TopN` returns original objects ranked by the extracted property.
  Register the object type in the session. `TopValues` returns extracted
  values in descending order. `Distinct` has no ordering guarantee.
* `GroupByWhen` applies a filter to each aggregate on the server.
  `Reduce[K]` projects typed values by cache key. `Reducer[K]` returns
  slices for multi-property projections. Use `any` for nullable group
  labels and values, and for POF keys that mix Java Integer and Long.
  In JSON, use a comparable key type that retains every key field in order.
  A reducer rejects null, duplicate and lossy key representations with
  `coherence.ErrInvalidJSONKey`. This includes reductions inside Priority,
  GroupBy and Composite. Group labels may still be null.
* A reducer returns a newly serialized result map. If the server has
  already changed a key, its original bytes cannot be recovered from
  that reply. For example, a registered POF key written with boxed Long 1
  can return with compact 1 after Java materializes the key. Use matching
  writers on all participants. Use a key or entry stream when you need
  to validate the stored key representation.
* `Priority` takes execution and request timeouts in milliseconds and
  scheduling priority 0, 1 or 2. Use 0 for default timeouts or -1 for none.
  Unsupported children fail before dispatch.
* `aggregators.Record()` returns an EXPLAIN plan. Use
  `aggregators.Record(aggregators.Trace)` for actual execution counts.
  Pass either to `coherence.Aggregate` or `coherence.AggregateFilter`.
  The result is a `*pof.QueryRecord` on both JSON and POF. Each partial
  exposes `PartitionSet.Partitions()` and ordered `Steps`, including
  nested steps, lookup records and elapsed milliseconds. An empty cache
  can yield zero partials. A nil lookup index means the index was absent.
  The existing `aggregators.QueryRecorder(mode)` returns a map. For POF,
  this map preserves integer counts and signed 64-bit partition words.
  POF supports standalone recording only. Explicit key sets, nested
  recorders and unknown modes are rejected before dispatch.

[NumericFixtures.java](NumericFixtures.java) generates the nine controls
and three results checked by [the Go codec tests](numeric_test.go).
[Live tests](numeric_live_test.go) cover both protocols and both stores.

[RecorderFixtures.java](RecorderFixtures.java) regenerates the two request
frames and five example plans in [recorder.hex](testdata/recorder.hex).
The [Python #395 fixtures](https://github.com/oracle/coherence-py-client/blob/852b602480acde9fd72faf28826727d51c5a0696/tests/fixtures/pof/RecorderFixtures.java)
cover empty, delta, bitset and full partition sets, nested filters,
residual scanning and a duration above the 32-bit range.

The [22 frames](testdata/aggregation.hex) come from
[AggregationFixtures.java](https://github.com/oracle/coherence-py-client/blob/22cb3099ddfb419274f14eaa0e8188048c7885dd/tests/fixtures/pof/AggregationFixtures.java).
Run `java -cp "$(cat "$work/cp")" AggregationFixtures.java > aggregation.hex`.
[Scripted tests](aggregation_test.go) verify SHA-256
`18ee6426fb639e2e6d655b04ee82907fbf5991b4e2e76a1f4dce65d63831f357`,
both protocols' request fields and the result encodings.
[Live tests](aggregation_live_test.go) exercise POF and Java storage.

### POF vector search

Use a session created with `coherence.WithFormat("pof")` and a server with
Coherence AI. The [live tests](vector_live_test.go) cover both gRPC protocols
on CE 15.1.1-0-6, 26.1.0-0-0, 26.10 and 27.01-SNAPSHOT (local build 69).
CE 14.1.2 lacks the required Java classes. The tests use both POF and Java
storage. JSON remains the default session format.

```go
// ctx is a context.Context and session is a POF session.
cache, err := coherence.GetNamedCache[string, pof.DocumentChunk](session, "documents")
if err != nil {
    return err
}
doc := pof.DocumentChunk{
    Text: "Go client guide",
    Vector: pof.FloatVector{1, 0, 0},
    Metadata: map[string]any{"page": int32(7)},
}
if _, err = cache.Put(ctx, "guide", doc); err != nil {
    return err
}
embedding := extractors.Extract[pof.FloatVector]("vector")
search := aggregators.SimilaritySearch(embedding, pof.FloatVector{1, 0, 0}, 5,
    aggregators.SimilarityOptions{
        Algorithm: aggregators.CosineDistance,
        Filter: filters.Equal(extractors.Extract[string]("text"), "Go client guide"),
        BruteForce: true,
    })
rows, err := coherence.Aggregate(ctx, cache, search)
if err != nil {
    return err
}
for _, row := range *rows {
    fmt.Println(row.Key, row.Distance, row.Value)
}
```

Each `pof.QueryResult` carries a `float64` distance and the decoded key and
value. Results retain server order and boxed widths, so Java Integer and
Long keys arrive as `int32` and `int64`. Use `extractors.Identity[any]()` when
the vector itself is the cache value. Use the same dimensions for all
stored and query vectors.

* `pof.FloatVector` holds finite float32 components. `pof.ByteVector`
  holds signed int8 components. Both must be nonempty. Ordinary `[]byte`
  remains a byte array.
* `pof.BitVector` takes Java BitSet bytes, least significant byte first.
  High zero bytes are discarded. An empty bit set can be stored but has
  no searchable dimensions.
* `pof.DocumentChunk` holds text, string-keyed metadata and an optional
  float vector. Metadata uses supported POF values and the session registry.
* The default is cosine distance. `InnerProductDistance` and
  `L2SquaredDistance` are also available. The client rejects squared L2
  for byte vectors on both protocols because
  [CE 15.1.1-0-6 can reverse rankings](https://github.com/oracle/coherence/issues/239).
* For approximate search, create `index := extractors.BinaryQuantIndex(embedding)`
  and call `coherence.AddIndex(ctx, cache, index, false)`. The optional second
  constructor argument specifies a positive oversampling factor, default 3.
  Leave `BruteForce` false to allow index use. Remove the index with
  `coherence.RemoveIndex(ctx, cache, index)`. The optional Java HNSW module
  has no Go binding.

[Wire tests](vector_test.go) compare values, index operations, searches and
results with [22 Java frames](testdata/vectors.hex). Each frame also passes
through `pof.RawValue`. To reproduce the frames, run
[VectorFixtures.java](https://github.com/oracle/coherence-py-client/blob/745790e35cf7c0006464419aa7be488d26b08fad/tests/fixtures/pof/VectorFixtures.java)
with the Coherence classpath in `cp`.

```sh
java -cp "$cp" VectorFixtures.java > vectors.hex
shasum -a 256 vectors.hex
```

Expected SHA-256 is `dfa95c1005fe58f8231c5270a18ce2eb7ec19a5fd7d9d8dafd49005165baea5b`.

## POF value types

Use Go's concrete types to choose the Java width. The same choice applies to
values, comparison operands and nested collections. Only stable types
can be [cache keys](#cache-keys).

| Go value | Java representation |
| --- | --- |
| `int16(1)`, `int32(1)`, `int64(1)` | Short, Integer, Long |
| `float32(1)`, `float64(1)` | Float, Double, including whole numbers |
| `pof.Character('€')` | Character, one non-surrogate BMP code point |
| `pof.BigDecimal` | BigDecimal with an exact coefficient, scale and width |
| `pof.Octet(255)` | One byte with bit pattern `ff` |
| `pof.BigIntegerOf(1)` | BigInteger, signed 128-bit |
| `pof.Binary{255}`, `[]byte{255}` | Binary, byte[] |
| `[]bool`, `[]int16`, `[]int32`, `[]int64` | boolean[], short[], int[], long[] |
| `[]float32`, `[]float64`, `[]uint16` | float[], double[], char[] |
| `pof.Date`, `pof.Time`, `pof.Timestamp` | Calendar day, wall time, date-time |
| `pof.YearMonthInterval`, `pof.TimeInterval`, `pof.DayTimeInterval` | POF raw intervals |
| `pof.ObjectArray`, `pof.SparseArray` | Object[] and a sparse array with explicit indexes |
| `pof.UniformCollection`, `pof.UniformArray`, `pof.UniformMap` | Containers with shared type declarations |
| `[]any`, `pof.Map` | A list and an ordered slice of map entries |
| `pof.Compact{Value: int32(1)}` | A compact constant without a boxed width |

For example, these entries coexist even though all seven keys have the
numeric value one or the Boolean value true.

```go
cache, err := coherence.GetNamedCache[any, any](session, "widths")
if err != nil {
    return err
}
values := map[any]any{
    int16(1): "short", int32(1): "integer", int64(1): "long",
    float32(1): "float", float64(1): "double",
    pof.Octet(1): "byte", true: "boolean",
}
if err = cache.PutAll(ctx, values); err != nil {
    return err
}
ok, err := cache.ContainsEntry(ctx, int64(1), "long")
```

`ContainsEntry` sends the key and value to the server even when the key is
resident locally. It distinguishes a missing key from a key mapped to null.
The [live tests](values_live_test.go) deliberately hold an update event
while checking membership on both protocols.

Use `pof.Map{{Key: int32(1), Value: "one"}, {Key: int64(1), Value: "long"}}`
to preserve entry order on the wire. Map keys may be nil, strings, booleans,
characters, boxed numbers or `pof.Binary`. Duplicate encoded keys fail locally. A server
may reorder map entries. Cache keys follow [stricter rules](#cache-keys).

### Primitive arrays, BigInteger and calendar values

Use `[]uint16` for Java char[] so every UTF-16 code unit survives, including
an unpaired surrogate. For text, use `utf16.Encode([]rune(text))`. A
`[]rune` is a Go `[]int32` and encodes as Java int[]. Each primitive array
retains its element type even when empty. Arrays are values only. A
`pof.FloatVector` has its own vector encoding and remains distinct from
a `[]float32`.

`pof.BigInteger` is comparable and supports keys, values and filter
operands. `pof.BigIntegerOf(1)` and `int64(1)` address different entries.
`NewBigInteger` copies a `*big.Int` and rejects values outside −2¹²⁷
through 2¹²⁷−1. `BigInt()` returns a new copy.

```go
large, err := pof.NewBigInteger(new(big.Int).Lsh(big.NewInt(1), 91))
if err != nil {
    return err
}
err = cache.PutAll(ctx, map[any]any{large: "large", pof.BigIntegerOf(1): "one"})
```

Use POF storage for calendar values. `pof.TimestampFromTime(t)` converts
a Go instant to UTC. To preserve a wall clock, specify the fields directly.
The zero zone (`pof.ZoneNone`), `pof.ZoneUTC` and `pof.ZoneOffset` with
zero hours and minutes have distinct encodings. The offset hour is signed
and the minute is always nonnegative. Calendar values cannot serve as keys.

```go
stamp := pof.Timestamp{
    Date: pof.Date{Year: 2000, Month: 2, Day: 29},
    Time: pof.Time{Hour: 12, Minute: 34, Second: 56, Nanosecond: 123456789,
        Zone: pof.ZoneOffset, OffsetHour: -3, OffsetMinute: 30},
}
```

The [live tests](types_live_test.go) cover arrays and BigInteger on both
Java and POF storage over v0 and v1. Calendar checks use POF storage only.
Java storage can normalize time zones. Peer clients also observed rejected
reads of `java.sql.Date`, `java.sql.Time` and `java.sql.Timestamp` after
successful writes on 26.1, 26.10 and 27.01 build 74.

### Tagged and uniform values

Use `pof.Character` for one Java Character, including U+0000. Go runes
encode as Integer. A supplementary character needs a string or a pair of
UTF-16 units in a `[]uint16`.

A `pof.BigDecimal` represents `Unscaled × 10^(-Scale)`. For example, the
following value keeps both trailing zeros in 12.00.

```go
amount := pof.BigDecimal{Unscaled: pof.BigIntegerOf(1200), Scale: 2}
items := pof.ObjectArray{pof.Character('€'), amount, nil}
slots := pof.SparseArray{
    Length: 8,
    Entries: []pof.Field{{Index: 1, Value: nil}, {Index: 5, Value: items}},
}
```

`Bits` defaults to the smallest exact width on write. Set it to 32, 64
or 128 to request a specific encoding. Reads retain the actual width.
The codec rejects overflow without rounding. Use `pof.NewBigInteger` for
coefficients beyond an `int64`.

| Bits | Maximum coefficient digits | Inclusive scale range |
| --- | --- | --- |
| 32 | 7 | −95 to 96 |
| 64 | 16 | −383 to 384 |
| 128 | 34 | −6143 to 6144 |

`ObjectArray` retains individual tags, including nulls. Sparse indexes
must increase strictly within the declared length. In the example, slot
0 is absent and slot 1 is present with a null value. The item budget
includes holes. Aggregators and processors keep their existing
`pof.Decimal` and `pof.ResultArray` result types. Registered properties
inside a result use the application's declared schema.

Uniform containers declare the type once. Each declared slot requires
a non-null value of that type, including the boxed number width. The
declaration survives even when the container is empty.

```go
scores := pof.UniformCollection{
    ElementType: pof.UniformLong, Values: []any{int64(0), int64(1)},
}
rows := pof.UniformMap{
    KeyType: pof.UniformString,
    Entries: pof.Map{{Key: "scores", Value: scores}, {Key: "next", Value: nil}},
}
```

* Collections, sparse arrays and maps support `UniformBoolean`,
  `UniformCharacter`, `UniformOctet`, `UniformShort`, `UniformInteger`,
  `UniformLong`, `UniformBigInteger`, `UniformFloat`, `UniformDouble`,
  `UniformString` and `UniformBinary` from package `pof`.
* Uniform collections, arrays, sparse arrays and maps can declare
  `pof.UniformType(10012)` for an application record. A session requires
  an explicit matching registration, even for an empty container.
  Data-only `pof.Encode` and `pof.Decode` use `pof.UserType` instead.
  `UniformDecimal32`, `UniformDecimal64` and `UniformDecimal128` take
  `pof.BigDecimal`. Zero Bits adopts the declaration. An explicit width
  must agree with it. Oversized coefficients and scales are rejected.
* Use `pof.UniformArray` also for String, Binary and BigInteger arrays. For
  primitive declarations use the corresponding Go slice. Java uniform
  Integer[] and int[] have the same wire representation.
* Set `SparseArray.ElementType` to declare uniform entries. Leave it zero
  for tagged entries. A `UniformMap` always requires `KeyType`. Leaving
  `ValueType` zero permits mixed values, registered records and nulls.
  Use `[]any`, `pof.ObjectArray` or `pof.Map` for fully tagged data.
* Use POF storage to preserve uniform declarations. Java storage can
  return individually tagged elements after conversion. A handle with
  value type `any` accepts both shapes.

Use POF storage for raw intervals. With zero years the month component
must be between −11 and 11. For time and day-time intervals only the
first nonzero component may be negative. Nanoseconds are stored directly.
These values, decimals, characters and containers are cache values only.

### Opaque future fields

`pof.NewRawValue` and evolvable readers can validate and preserve
uniform application records (IDs 1000 and above), uniform decimal32,
decimal64 and decimal128 elements, and Java RawQuad payloads. An old
reader can edit a known field without constructing the objects in the
future fields. Preserve its `Evolution` state on the edited record.

Raw frames keep every bit of a quad. There is no conversion to float64.
For a uniform record collection, `Property(3, 1, 0)` reads field 0 of
the second record in property 3. Replacing a whole element requires
the same record type ID. Map keys are checked for duplicate encodings
in uniform maps. Application equality is outside this structural check.

[Java controls](OpaqueFixtures.java) check ten [Go edits](opaque_test.go)
against independently serialized records. Nine have a typed equivalent.
RawQuad stays opaque. The new declarations apply to values. Cache key
eligibility and reference graph grammar are unchanged.

### Editing map entries

Use `frame.MapValue(key)` with a standalone `pof.RawValue` key. Matching
uses exact POF bytes, including numeric type, decimal scale and record
version. A mapped null is present. A second identical match is ambiguous
and fails. To change a nested map, obtain its frame with `Property`, edit
that frame with `WithMapValue(key, replacement)`, then put the updated
frame back with `WithProperty`. Declared slots require their original
tag and width. Use `InsertMapValue` to append a new pair and
`WithoutMapKey` to remove one.

Edits return complete, revalidated frames. Use `ExtractDelta` and
`ApplyDelta` to exchange [binary changes](../../docs/local-pof-deltas.md)
locally. No edit traverses reference identities or infers Java object
equality. The enclosing depth, item and byte limits still apply.

### Indexed records without a registry

Use `pof.Encode` to build an owned `pof.RawValue` from application data.
`pof.Decode` reads that frame as indexed data, without running registered
readers. This example produces the shared Java Account v2 fixture.

```go
frame, err := pof.Encode(pof.UserType{
    TypeID: 10002, Version: 2,
    Fields: []pof.Field{
        {Index: 0, Value: "Ada"},
        {Index: 1, Value: int64(42)},
        {Index: 2, Value: "EUR"},
    },
})
if err != nil {
    return err
}
record, err := pof.Decode(frame)
```

Use `Property` and `WithProperty` for a local edit without a schema. For
example, to change the balance in the Account above while preserving the
owner, version and any unknown fields:

```go
balance, err := pof.Encode(int64(43))
if err != nil {
    return err
}
edited, err := frame.WithProperty(&balance, 1)
if err != nil {
    return err
}
owner, present, err := edited.Property(0)
```

The path follows the wire format. An index chooses a property in a record
(including a hierarchy level) or a zero-based position in a collection,
object array, primitive array or sparse array. For example, if a collection
contains Accounts, `accounts.WithProperty(&balance, 0, 1)` replaces the
balance in the first Account.

* An absent record property or sparse hole returns `present == false`.
  A nil replacement pointer removes such an entry. A frame from
  `pof.Encode(nil)` stores an explicit null in a tagged slot.
* Dense positions can only be replaced. Sparse edits keep the original
  logical length. Missing parents and out-of-range positions are errors.
* In a uniform container, reads restore the declared type tag and writes
  require that exact type. For a Long slot use `pof.Encode(int64(1))`.
  Compact integers, narrower types and nulls are rejected.
* A byte array exposes Octets. Binary and maps have no positional access.
  In a Java char array an unpaired surrogate is preserved when editing
  another position, but cannot be selected as a standalone Character.
  These methods do not traverse reference graphs.

The result must still meet all codec limits. Edits are local and preserve
the original frame. A later unconditional Put can overwrite a concurrent
update. [NestedEditFixtures.java](NestedEditFixtures.java) produces complete
Java frames for a nested replacement, sparse deletion and insertion.

Indexes must increase strictly from 0 through 2147483646. Gaps are allowed.
Java reserves 2147483647. The explicit fields retain zero, false and nil.
`pof.Compact` preserves tiny integers (`int32` −1 through 22), booleans,
empty strings or lists, and `float64` infinities and NaN. Neither compact
constants nor unbound records can serve as cache keys. Use registered
structs for typed reads or [forward the frame](#forwarding-pof-values).

## Cache keys

Use the same Java types and schemas on every client. `pof.NewKeySerializer`
enforces the same key rules as the map and cache handles. A concrete `int`
handle maps to Java Integer. With `K = any`, use `int32(1)`, `int64(1)` and
`true` for three distinct Java keys. An untyped `1` would be a Go `int` and
is rejected on that handle. Use stable scalar keys or [fixed-schema
structs](keys_test.go) whose fields determine their full wire identity.
Portable readers and writers must be deterministic and lossless. The client
checks Go equality after a round trip and verifies the exact bytes of keys
received in pages, bulk results, events and similarity search results.

Match the Java writer for every key property. For example, after writing
the tenant at index 0, use `w.Write(1, id)` for Java `writeLong` and
`w.WriteObject(1, id)` for Java `writeObject` with a boxed `Long` (Go
`int64`). At index 1 the primitive writer omits zero and compacts one.
The boxed writer preserves both as explicit Long values. A reader can
decode either as the same Go number, but a key must re-encode exactly or
the client returns `pof.ErrUnsupported`. Ordinary values retain their
existing decoding behavior.

The [nine key frames](testdata/key-identity.hex) cover both writers for
0, 1, 42 and 9007199254740993, plus boxed null. To reproduce them, run
[KeyIdentityFixtures.java](https://github.com/oracle/coherence-py-client/blob/883be59855bd660fa1ddfd07e61530faf0c340df/tests/fixtures/pof/KeyIdentityFixtures.java)
with the CE classpath below and compare its output with the checked-in file.

Use `pof.BinaryKey([]byte{0, 255})` for an immutable Binary key. Its string
representation holds arbitrary bytes. On mixed handles, use
`pof.Float32NegativeZero`, `pof.Float64NegativeZero`, `pof.Float32NaN`
and `pof.Float64NaN` for the four special Java Float and Double keys.
These `pof.FloatKey` constants keep the two widths and both signs of zero
distinct and allow a canonical NaN to be found again in a Go map.
Use ordinary `float32` and `float64` for other floating-point keys.
Values still decode to the ordinary POF value types.

POF rejects pointers, slices, evolving records, interface fields, native
floating-point NaN and negative zero, noncanonical NaN payloads, missing
or null keys and duplicate encoded bulk keys. A comparable Go type alone
does not establish a stable wire identity.

Both protocols send the complete external frame and defer partition resolution
to the service. For custom placement, register the ordinary Go portable
schema and its matching Java class implementing `KeyAssociation` or
`KeyPartitioningStrategy.PartitionAwareKey`. These cases are tested on POF
storage. Go does not infer routing from fields or add partition decorations.
`AssociatedWith` scopes a query without changing key placement. The Java test peer
checks internal partition decoration separately and compares the logical key
with the original external frame. For S1 CompositeKey ("west", 9007199254740993L)
the frame is `15919c0100004e04776573740142818080808080802040` and the default
257-partition service selects partition 110.

## Forwarding POF values

Use a POF session and declare `pof.RawValue` as the map or cache value type.
For example, this function takes an external frame from a trusted producer.

```go
func store(ctx context.Context, session *coherence.Session, frame []byte) error {
    value, err := pof.NewRawValue(frame)
    if err != nil {
        return err
    }
    cache, err := coherence.GetNamedCache[string, pof.RawValue](session, "pof-accounts")
    if err != nil {
        return err
    }
    _, err = cache.Put(ctx, "a", value)
    return err
}
```

The constructor checks one external marker and a complete root within the
reader's supported forms and limits. It copies the input. `Bytes()` also
returns a copy. A raw value bypasses Go application readers, writers and
schema lookup. This validates structure only. A server that must convert
the value needs the corresponding application type. The zero value is invalid.
A normal `[]byte` is still POF octet data.

For raw Get, a missing entry returns nil. A stored POF null with bytes
`1564` returns a non-nil value. Put has no previous-value presence flag.
A v1 proxy converting to Java storage can return `1564` for an absent
previous entry. The raw API preserves that frame. Do not infer previous
presence from Put alone.

The [S2 conversion checks](https://github.com/oracle/coherence/issues/217)
measure Account values for isolated CRUD and bulk operations. They exclude
key routing, control objects, protocol envelopes and listener delivery.
Matching bytes alone cannot establish pass-through. The probe also requires
zero application codec calls on both members for matching POF storage and
observed conversion for Java storage. In particular, [v0 full key
events](https://github.com/oracle/coherence/issues/217#issuecomment-8102823642)
can invoke application codecs even when CRUD does not.

## Evolving a value schema

Use `pof.RegisterEvolvable` for classic append-only POF values. For example,
the v1 mapping below knows properties 0 and 1. The last index stays 1 even
when the writer omits a zero balance. The state accessor must return the
address of the record's own `pof.Evolution` field.

```go
type Account struct {
    Owner   string
    Balance int64
    State   pof.Evolution `json:"-"`
}

var registry pof.Registry
err := pof.RegisterEvolvable(&registry, 10002, 1, 1,
    func(w *pof.Writer, a Account) {
        w.Write(0, a.Owner)
        w.Write(1, a.Balance)
    },
    func(r *pof.Reader) Account {
        return Account{Owner: pof.Read[string](r, 0), Balance: pof.Read[int64](r, 1)}
    },
    func(a *Account) *pof.Evolution { return &a.State },
)
```

Check the registration error before creating a session. Each session snapshots
its registry. Make the callbacks safe to share across goroutines.

When v1 reads a v2 Account, `State.DataVersion()` returns 2. Edit the value
in place or copy it with its state intact. Writing it back retains property 2
(currency) byte for byte and writes the higher of the data and implementation
versions. A record constructed from scratch has no future properties. Use a
fixed schema for keys, since schema evolution can change key bytes.

Declare the highest known index explicitly and append new properties above it.
The reader validates the future suffix using the codec's supported wire forms,
including nested portable records. The same byte, item and depth limits apply.
Unsupported forms, references, out-of-order properties and incompatible state
fail the operation. Unread properties inside the known range are discarded.
Use `pof.ReadOptional[string]` to distinguish an empty string from a null or
absent value. On write, pass a `*string` to match Java `writeString`. A nil
string pointer writes null at the first property and omits it at later indexes.
Passing an untyped `nil` matches `writeObject(index, null)` and always writes a
null marker. The first primitive property is explicit. Later primitive
writes omit integer zero and false, and compact true and small integers.
`WriteObject` always writes an explicit property, including zero, false
and null. Both methods share the same increasing sequence of indexes.

These Java encoding rules apply to both registration methods. They can change
the bytes of a portable key written by the initial Go POF implementation,
particularly with a small first Long or a later Integer or Boolean. If you
used that implementation for keys, compare serialized key bytes and migrate
affected entries before mixing client versions. Root primitives and the S1
composite key retain their existing encodings.

To verify the edited v3 frames independently, download the pinned
[EvolutionFixtures.java](https://github.com/oracle/coherence-py-client/blob/e6913df9e08d97d747658b97d7145fb405fc33ab/tests/fixtures/pof/EvolutionFixtures.java)
and use the CE classpath below from the Go repository root. This covers
unknown nested records and an object array containing a character and a decimal.

```sh
go test -v ./coherence/pof -run '^TestEvolutionPreservesOpaqueBytes$' > "$work/edits"
java -cp "$(cat "$work/cp")" EvolutionFixtures.java $(awk '/edited v3:/{print $NF}' "$work/edits")
```

### Inherited Java portable types

Use `pof.RegisterPortable` for a Java hierarchy that uses
`PortableTypeSerializer`. Each class has a separate type ID, implementation
version and set of indexed fields. Register the base first. Embed
`pof.PortableState` as the first field of the base and embed each parent by
value as the first field of its child. Export these fields and the parent types.

```go
type Person struct {
    pof.PortableState
    Name *string
}
type Employee struct {
    Person
    Balance int64
}

var registry pof.Registry
if err := pof.RegisterPortable[Person](&registry, 10110, 1,
    pof.PortableField{Index: 0, Name: "Name"}); err != nil {
    return err
}
if err := pof.RegisterPortable[Employee](&registry, 10101, 2,
    pof.PortableField{Index: 0, Name: "Balance"}); err != nil {
    return err
}
```

Declare every field introduced at the current level in increasing index order.
Use `bool`, `int32`, `int64`, `string` or `*string` for primitive and String
writers. Set `Boxed: true` for Java `writeObject`. For example, a nullable
boxed Long uses `*int64` to distinguish null from zero. Register nested
application records before their containing schema.

Copy or update the value returned by the cache to preserve its state.
`DataVersion()` reports the incoming leaf version and `DataVersionFor(id)`
reports each received class version. A missing level starts with Go zero
values. When writing, each level uses the higher of its received and local
versions. Append fields above the last known index. An undeclared field
inside the known range fails decoding. The codec validates and retains the
unread suffix of each known level and the complete contents of unknown
levels under one byte, item and depth budget. Reuse the original registration
when writing those values. These evolving records are values only.

The [hierarchy exchange](hierarchy_test.go) uses separate old and new Go
sessions on POF storage over both protocols. The newer schema adds an
intermediate class, appends fields at both existing levels and changes both
versions. [HierarchyFixtures.java](HierarchyFixtures.java) from
[Python #408](https://github.com/oracle/coherence-py-client/pull/408)
regenerates [seven frames](testdata/hierarchy.hex) and checks three edited
frames read directly from the cache. A converting service needs matching Java
classes and registrations. Typed hierarchy schemas do not load classes automatically or resolve
references. Use the separate data-only graph API for references between
application records.

### References between application records

For a peer configured for reference-enabled POF, use `pof.EncodeGraph`
with pointers to unbound records. This stores each distinct pointer once.
Repeated pointers preserve identity, including links to the root.

```go
root := &pof.UserType{TypeID: 10020}
child := &pof.UserType{TypeID: 10020}
root.Fields = []pof.Field{{Index: 1, Value: child}, {Index: 2, Value: child}}
child.Fields = []pof.Field{{Index: 2, Value: root}}
frame, err := pof.EncodeGraph(root)
if err != nil {
    return err
}
copy, err := pof.DecodeGraph(frame)
```

Each call creates its own identity table. The supported wire form has an
application record as the root, consecutive record identities beginning
at one, and references only to records already encountered. Reference
tracking does not extend to the containers themselves or to cache keys.
Use a `RawValue` for forwarding. Ordinary registered values, evolution
suffixes and property splicing retain their existing restrictions. Decode
the graph, edit it and encode the root again to preserve shared references.

[The Java fixture](ReferenceFixtures.java) uses a dedicated reference-enabled
context to check shared and equal-but-distinct children, self references and
back references. It does not enable references on the shared servers.

### Reproducing the additional Java type fixtures

The [type tests](types_test.go) use [TypeFixtures.java](https://github.com/oracle/coherence-js-client/blob/4e3155dc933854649fdd41d49e213205f6c5122a/test/pof/TypeFixtures.java)
from JS #248. The [future field tests](future_test.go) use
[FutureFixtures.java](https://github.com/oracle/coherence-py-client/blob/16862ed56c6f4d663099dcb99c6155f8bce73b4e/tests/fixtures/pof/FutureFixtures.java)
from Python #399. The [uniform container tests](containers_test.go) use
[UniformFixtures.java](https://github.com/oracle/coherence-py-client/blob/802283090607261fac1620f2141b812b3bc1bb35/tests/fixtures/pof/UniformFixtures.java)
from Python #403. All three generated files are checked by digest.
The 33 future fields and 22 uniform examples each produce a v3 Account.
The tests compare a v2 binding's edit with an independent typed v3 write.
Only the balance changes, from 42 to 43.
The original property bytes, including any unknown nested values, remain
intact. The original byte, item and depth limits also apply when writing
the edited record inside another collection.

With all three sources in `$work` and the CE classpath in `$work/cp`, run from
the Go repository root using JDK 17 for CE 14/15 or JDK 21 for CE 26/27.

```sh
cp=$(cat "$work/cp")
javac -proc:none -cp "$cp" -d "$work" "$work/TypeFixtures.java" "$work/FutureFixtures.java" "$work/UniformFixtures.java"
java -cp "$work:$cp" grpc.client.interop.TypeFixtures > "$work/types.hex"
java -cp "$work:$cp" grpc.client.interop.FutureFixtures > "$work/future.hex"
java -cp "$work:$cp" grpc.client.interop.UniformFixtures > "$work/uniform.hex"
cmp "$work/uniform.hex" test/pof/testdata/uniform.hex
cmp "$work/types.hex" test/pof/testdata/types.hex
cmp "$work/future.hex" test/pof/testdata/future.hex
go -C test test -count=1 -v ./pof -run '^Test(FutureFields|JavaUniformContainers)$' > "$work/go-edits"
java -cp "$work:$cp" grpc.client.interop.FutureFixtures $(awk '/edited future /{print $NF}' "$work/go-edits")
java -cp "$work:$cp" grpc.client.interop.UniformFixtures $(awk '/edited uniform /{print $NF}' "$work/go-edits")
```

## Offline and scripted tests

The tests use the pinned data and a loopback gRPC server for v1 negotiation,
serializer rejection, v0 fallback, three proxy restarts with fresh cache IDs, and
page decoding failures. No external server or JVM is required.

Run both suites from the repository root.

```sh
go test -race ./internal/pofvectors ./coherence/pof
go -C test test -race ./internal/indexcheck ./pof/...
```

To supply a Java peer with independently generated frames, choose an output file
and disable test caching. The file maps each of the 49 root vector IDs to its
lowercase hexadecimal gRPC value.

```sh
COHERENCE_POF_VECTOR_OUTPUT="$PWD/go-pof-frames.json" \
  go test -count=1 -run '^TestJavaVectors$' ./coherence/pof
```

The SHA-256 pin covers all 49 root vectors, five invalid cases and seven
classic portable property vectors in the same manifest. The property tests
replay Java writes with the declared integer widths, including signed bounds.

The writer takes logical inputs from the manifest. The tests compare the result
with the Java bytes for canonical examples and check decoded values for every
example. A frame adds one external marker to the entire raw root. A valid root
can itself start with `0x15`, as in the BigDecimalMax example.

## Live tests

Use an isolated [Java S2 fixture](https://github.com/oracle/coherence/issues/217)
with a plaintext endpoint in the default scope. The fixture must map
`pof-*` to ConfigurablePofContext storage and `java-*` to DefaultSerializer
storage. Type 10002 is the fixture's Account v2. Java storage must allow that
specific class in the test JVM. Include the JSON serializer and conversion
fixture resources for both sessions. Keep production policy unchanged.

Set `HOST` and `PORT` to the fixture endpoint. The live test creates unique
cache names for primitive round trips, bulk requests, invalid keys and an
intentionally mismatched Account reader. The evolution test also opens two
sessions for the same cache. The v1 client edits a v2 Account from 42 to 43
and the v2 client verifies the currency and data version on both storage types.
The routing test runs JSON and POF sessions concurrently on distinct caches
and maps, checks conditional updates, previous values, key events, presence,
bulk reads and unfiltered iteration, and verifies the negotiated protocol.

```sh
GO_POF_TEST_ADDRESS="$HOST:$PORT" go -C test test -race -count=1 -v ./pof -run '^TestLive'
```

The default expected protocol is v1. For v0, start a fresh fixture with
`-Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled=false`
on the proxy JVM, and run the same command with `GO_POF_TEST_PROTOCOL=0`.
The client must detect the missing v1 service itself.

The membership test runs JSON and POF sessions through the [S3 transition cases](https://github.com/oracle/coherence/issues/218)
on both storage services. It acknowledges a lite deletion/updated-left
subscription (0x14) before a full insert/entered/within subscription (0x29).
A subsequent update on the same key bounds each ignored case. The test also
checks expiry and standalone lite delivery.

Use `coherence.ReconcileEntries(ctx, cache, predicate, keys)` to refresh a
specific set of keys without reading or populating a near cache. On success,
replace the requested memberships using the returned map. A missing key in
that map no longer belongs to the result, whether it expired, was removed or
stopped matching. Check map presence separately from a zero or null value.
On error discard the entire attempt. This operation does not freeze concurrent
writes. Track keys changed during a read for the next pass.

The client groups stable POF keys and string, Boolean and int32 JSON keys
into queries of up to 256 unique keys using `filters.InKeySet`. POF preserves
each key's encoded root, including registered fixed-schema keys. For other
stable JSON keys it scans the original predicate once and retains only the
requested identities. Duplicate matches, a key outside its restricted batch,
or a terminal error discard the whole result. A server or decoding error
never triggers this fallback. The [repair tests](repair_live_test.go) inspect
each outgoing restriction and every returned key frame on both protocols,
including equal-valued numeric keys, both signs of zero, canonical NaNs,
Binary and registered keys.

When consuming
`EntrySetFilter` directly, drain the channel or cancel the context if stopping
early. A terminal error invalidates any previously delivered rows.

The [view predicate tests](view_predicates_live_test.go) compare local
membership with an independent filtered query after every change. They
exercise LIKE with and without an escape, Regex, Present with a stored null,
collection predicates, key comparisons and direct POF paths. Each view
observes expiry, recovers a deliberately missed insert and receives a
subsequent delete. Binary paths require POF storage and a POF session.

The keys-only cases use a string value binding while a peer writes integers.
They exercise predicate entry and exit, a missed removal, recovery, expiry
and a present null. A four-byte budget fits the serialized key alone.
Scripted tests require two lite subscriptions, key-only requests, a 257-key
overlap and a second repair of a key changed while the last batch is in flight.

Projected views map integers to Long values above 2^53 and to null. The
live peer checks detached reads, membership transitions and a missed
update. [Scripted tests](projected_view_test.go) cover changes that leave
the projection equal, a real mismatch, 257-key repair, failed mappings
and the combined event and staging limit.

[Server-side projections](server_view_live_test.go) check property extraction
on an Account with a separate balance predicate. The POF reader has no
Account binding. A null projection still represents a matching entry.
The tests check updates, entry and exit, deletion and reload after a stream
interruption. Scripted tests verify the same extractor processor on repair,
publication only after completion, and independent membership checks for v0.

Local equality indexes on projected views check migration between buckets,
null membership, deletion, generation retirement and reattachment after
recovery. Unit tests compare against a local scan for boxed Integer and
Long, multiple keys per result and a separate byte limit on each index.

The same live suite filters detached rows and keys with `Select` and reads
inclusive, exclusive and open-ended ranges with `coherence.RangeKeys`.
[Local query tests](../../coherence/view_query_test.go) exercise tied
ranks, nulls, signed zeros, NaN, dirty repairs and commits during decoding.
A gap retires both the equality and range lookups on that generation.

Local change streams on both views check the initial image, transitions,
a reset followed by synchronized replacement and early close. The keys-only
stream also checks deletion on expiry. The projected stream verifies both
old and new results and distinguishes a null member from a delete.

The [CQC live tests](view_live_test.go) use separate reader and writer sessions
for each protocol, client format and storage service. The [v1 timing test](view_barrier_test.go)
holds the actual terminal responses for both listener registrations, the full
scan and the first repair. It mutates the same key through the independent
writer and forwards each event before releasing the response.

The [recovery test](view_recovery_live_test.go) drops a live update and
interrupts the view stream three times per case on both protocols. It
exercises JSON with and without near caching and native POF, each against
Java and POF storage. It checks convergence after sustained writes, clear,
expiry, truncate with immediate insert, release, destroy and same-name reuse.
Verification polling stays off so it cannot hide missed notifications.
Run the same fixture command with
`-run '^TestLive(CQC|ViewPredicates|RepairKeys)'` to select the CQC tests.

The [listener recovery test](listener_recovery_test.go) uses the same fixture
with `-run '^TestLiveListenerRecovery'`. It interrupts all event streams three
times while keeping the client connection up, then restarts the loopback
proxy three times with a write during each outage. It checks two cache names,
same-name map and cache handles, six active listeners, one removed listener,
two independent CQCs and a warmed near cache for each strategy
(`ListenAll` and `ListenAllInvalidate`) with JSON and POF. It also
checks POF without a near cache. The relay counts
replacement streams. Each round checks the new value and sends a further
update to detect missing or duplicate callbacks. Backoff cannot guarantee
delivery after a silent server-side loss such as [Coherence #231](https://github.com/oracle/coherence/issues/231).

The [near-cache read test](near_fill_live_test.go) uses the same fixture
with `-run '^TestLiveNearFill$'`. A loopback relay holds a real Get response
or the end of GetAll while a separate session changes the data. It waits
for the corresponding listener event before releasing the response. Cases
include a newer read of the same key, remote clear and truncate, expiry,
delete and reinsert, duplicate and missing keys, and cancellation before
completion. JSON refresh, POF refresh and POF invalidation run against both storage formats.

Run `-run '^TestLiveNearInvalidate$'` for the [invalidate-on-change cases](near_invalidation_live_test.go).
The relay delays a real update event until after a local write and a second
read. The tests check the same handle and a same-name sibling, peer writes,
conditional failures, key and filter processors, a shared full listener,
expiry, truncate and destroy. The [ownership test](near_ownership_live_test.go)
mutates single and bulk results, event payloads and write inputs across
both strategies. Use `-run '^TestLiveNear'` for the near-cache tests and
`-run '^TestLiveListenerRecovery/.*-invalidate'` for the outage cases.

### Map event metadata

On both protocols, `MapEvent.IsSynthetic()` and `MapEvent.IsPriming()` report
the server flags independently of key or value decoding. Call `SetPriming()`
on a listener before adding a new key subscription to request the current
mapping. A priming notification can be synthetic without indicating expiry.
Only v1 supplies `IsExpired()`. On v0 it returns `false, coherence.ErrNotSupported`.

[Live checks](event_metadata_test.go) distinguish priming from later updates
and TTL expiry from explicit deletion. They repeat the checks across stream
recovery, including lite subscriptions upgraded to shared full delivery.

### Event filters, conditional indexes and priority

Use the same filter instance when adding and removing a listener. The
following filters are complete event selections. Pass them directly to
`AddFilterListener`, outside any value predicate.

- `filters.ValueChange(extractors.Extract[int32]("balance"))` selects updates
  that change the extracted property. Use a materialized value extractor.
- `filters.CacheEvent(filters.MaskDeleted, nil, filters.Synthetic)` selects
  synthetic deletions. Use `filters.Natural` for explicit deletions.
  Synthetic events can also result from eviction. Only v1 reports expiry.
- `filters.SemiLite(filters.MaskUpdated, nil)` requests the new value and
  omits the old one. Use a full listener on a POF session. The default
  Java JSON aliases lack this transformer. A transformed event is delivered
  by filter ID, so it cannot replace a same-key listener's original values.

For a map with `int32` values, use the same predicate, extractor and forward
setting to register and remove a conditional index.

```go
id := extractors.Identity[int32]()
high := filters.Greater(id, 10)
if err := coherence.AddConditionalIndex(ctx, m, high, id, true, true); err != nil {
    return err
}
defer coherence.RemoveConditionalIndex(ctx, m, high, id, true)
```

The first boolean orders the index. The second enables forward lookup by
key. Removing just the underlying extractor can leave the conditional index
registered. When entries are excluded, a range query can still require a
scan. The [live test](extend_live_test.go) checks both the reported index
and actual TRACE candidates before and after changes and removal.

`filters.Priority(-1, 5000, 1, high)` and
`processors.Priority(-1, 5000, 1, processors.ExtractWith(id))` wrap a
query filter and an entry processor respectively. The arguments set execution
and request timeouts in milliseconds followed by scheduling priority
(0 through 2). Zero selects the default timeout and -1 disables that server
timeout. The Go context still limits the caller's wait. A timeout does
not indicate whether a mutation ran.

[ExtendFixtures.java](ExtendFixtures.java) generates and independently
decodes [eleven controls](../../coherence/testdata/extend.hex). The
shared Java fixture remains unchanged.

### Projected map events

Use `ListenProjected` when the callback needs one property of the old
and new values. For example, given a cache of strings keyed by string,
receive the length of each changed value.

```go
sub, err := coherence.ListenProjected(ctx, messages, nil,
    extractors.Extract[int32]("length()"),
    func(e coherence.ProjectedEvent[string, int32], err error) {
        if err != nil {
            log.Print(err)
            return
        }
        if e.New != nil {
            fmt.Println(e.Key, e.Type, *e.New)
        }
    })
if err != nil {
    return err
}
// When finished, pass a live context to sub.Close(ctx).
```

A nil predicate matches all entries. For a subset, pass a supported
view predicate on the original values. The
server applies the extractor to materialized values. Identity, property
and chained property extractors are supported. Key, binary path and multi
extractors are rejected. The server's class access rules still apply.

The key keeps its source type. The selected property's type determines
the new and old value pointers, which can be nil on insertion, deletion
or a null result. An absent expiry flag is nil on v0. A decoding failure
is delivered to the callback. Check the error first. The subscription
shares the acknowledged listener registry and its recovery behavior.
A gap can lose events. Closing unregisters just this callback, and queued
callbacks may finish. Ordinary key listeners receive original values.

A map trigger changes writes across clients. It has a different lifetime
from a projected listener. In a split-member test on CE 27.01 snapshot
78 a Java FilterTrigger continued to ignore rejected writes from a peer
after the session that installed it closed. Explicit removal from the
peer restored normal writes. Go does not install cache-wide triggers
through the listener API.

### Independent near-cache readers

Open one or more read-only readers on an existing `NamedMap` or
`NamedCache`. The source can have a near cache of its own. Each reader
goes directly to the service on a miss. Use `NewNearReader` for typed
JSON or POF values and `NewEncodedNearReader` for POF frames with the
source's typed keys. For example, given a POF cache named `accounts`
with string keys, a function returning an error can use both readers.

```go
typed, err := coherence.NewNearReader(ctx, accounts)
if err != nil {
    return err
}
defer typed.Close()

frames, err := coherence.NewEncodedNearReader(ctx, accounts, coherence.NearCacheOptions{
    InvalidationStrategy: coherence.ListenAllInvalidate,
    HighUnitsMemory:      4 * coherence.MB,
})
if err != nil {
    return err
}
defer frames.Close()

account, err := typed.Get(ctx, "a")
if err != nil {
    return err
}
rows, err := frames.GetAll(ctx, []string{"a", "b"})
if err != nil {
    return err
}
fmt.Println(account, len(rows), frames.Stats().SizeBytes())
```

The default is 1,000 entries with a one-minute local TTL. An explicit
`NearCacheOptions` replaces those defaults. Use `ListenAllInvalidate`,
`ListenPresent` or `ListenAuto` and one positive limit, either `HighUnits` or `HighUnitsMemory`. The
byte limit counts serialized key and value bytes. A zero TTL disables
local expiry for those invalidating strategies. Hits update recency without
extending the TTL. For immutable keys, [ListenNone](../../docs/near-and-trigger-lifecycle.md#listener-free-caching)
requires a positive TTL and one capacity limit. Peer updates and expiry
can be invisible until the local deadline.

`GetOrDefault` uses the default only for an absent key. A typed null
returns nil and stays uncached. An encoded reader can retain a stored
null frame (`1564`) and unregistered portable values. `GetAll` returns
an unordered slice of present entries after successful completion.
It omits absent keys, retains null rows and admits no rows on failure.
Returned values are independent of later eviction or reader closure.
Concurrent single-key misses can share a load. Canceling one caller
leaves other waiters active.

Write through the backing handle. Mutations fence the affected keys
through completion. A reader opened during a write bypasses its local
cache until all writes already in progress on the source have settled.
Each reader limits outstanding fills to 256. Unbounded writes or more
than 256 pending key reservations fence the entire reader group.
`Stats().GetCacheBypasses()` counts skips separately from hits and
misses. `GetCacheInvalidations()` counts actual resident removals
separately from capacity pruning and local expiry.

With `ListenPresent`, the first cacheable miss waits for the proxy to
acknowledge a lite key listener before requesting the value. There is no
all-entry subscription for this reader. `ListenAuto` selects the same
strategy. A cold bulk read can need a registration per key under a single
deadline. Consider `ListenAllInvalidate` for large working sets.
Missing entries, failed fills, local expiry, invalidation and capacity
eviction release unused routes asynchronously. A rejected registration
fails the read. Pending removals are bounded alongside active fills.
Reads bypass admission if removals fall too far behind.

Readers share the source's acknowledged subscriptions for the same selector. A public full listener
can upgrade a shared route. The group keeps full delivery until the last subscriber
leaves. Invalidation uses only the key, before user callbacks. A detected
gap clears all readers and prevents hits and fills until acknowledgement.
Backing calls can still fail during an outage. Truncation clears the
readers. Release, destruction and session shutdown close them.

`Close()` is idempotent and cancels that reader's pending reads with
`coherence.ErrNearReaderClosed`. Other readers, listeners and continuous
query caches remain usable. For a complete local set of matching entries,
use a read-only continuous query cache. Eviction means a near reader
cannot represent a complete query result.

### POF near-cache configuration

Pass the option to either named map or cache creation on a POF session.
This example uses the registered Account type from the evolution test.

```go
near := coherence.WithNearCache(&coherence.NearCacheOptions{
    InvalidationStrategy: coherence.ListenAllInvalidate,
    HighUnitsMemory:      4 * coherence.MB,
})
accounts, err := coherence.GetNamedCache[string, account](session, "accounts", near)
```

For refresh, set `InvalidationStrategy` to `coherence.ListenAll` or omit
the field. This strategy takes full original events for the entire cache.
An insert or update replaces only an existing resident and restarts its
local TTL. A read may still see the old value until the event arrives.
A projected listener can share the handle without replacing original values
with projections. The front stores owned frames and decodes on each hit
outside the listener lock. An invalid frame, omitted value, oversized
replacement or delete evicts the old entry. A subsequent type mismatch
discards the resident and reads from the service. Independent near readers
default to invalidation.

The listener is acknowledged before the handle is returned. With
`ListenAllInvalidate`, a change
evicts by key, even if a shared full listener cannot decode the value.
The next read uses the backing service. During a detected gap, reads bypass
local state until subscriptions are acknowledged again. Choose an optional
local TTL to bound how long entries survive silently missed notifications.

The byte budget counts framed keys and values. Hits decode composite values
with the session registry and return independent copies. A missing entry
uses the caller's default. A present typed POF null returns nil and stays
uncached. A `pof.RawValue` handle can cache a present `1564` frame and
forward unregistered values without decoding their application types.
For an encoded near cache, use the same option with
`coherence.GetNamedCache[string, pof.RawValue](session, "accounts", near)`.
An ordinary typed `GetNamedMap` for that name has its own read path.
With invalidation, writes through either handle evict affected local frames.
The [encoded tests](values_live_test.go) exercise membership during a held
event, recovery after a lost event stream, and remote truncation.
The [Java-key exchange](keys_test.go) verifies selective eviction of
Integer, Long, Boolean and registered composite keys.

The separate driver takes `HOST PORT CACHE OP`. Build it once from the
repository root. Each invocation uses a fresh client session, performs one
operation and checks the result. It prints the actual gRPC message payloads
in hex and exits unsuccessfully on a mismatch. Use only test data.

```sh
driver="$(mktemp -d)/go-pof-driver"
go -C test build -o "$driver" ./pof/driver
for storage in pof java; do
  cache="$storage-go-$(uuidgen)"
  for op in put overwrite get putall getall; do
    "$driver" "$HOST" "$PORT" "$cache" "$op" || exit 1
  done
done
```

The first put writes Ada's EUR account at key `a` with balance 42 and expects
no previous value. Overwrite expects 42 and sets 43. Get expects 43. PutAll
sets `a` to 42 and `b` to 43. GetAll verifies both keys in any order. The
driver leaves the entries available to a Java reader. Record the CE core
and proxy build IDs with the traces. Use the Java storage and proxy counters
to distinguish binary pass-through from a conversion that returns identical
bytes.

## CI conformance evidence

The stock gRPC matrix runs a separate pair of Java processes for each
protocol after the image smoke tests. [The runner](../../scripts/test-conformance.sh)
uses the libraries from that exact container. It checks the Java checkout
and S1 manifest against the [live pin](../../java/coherence-go-test/conformance/fixture.json).
The offline Go test checks the same pin against the embedded vectors.
The test configuration and extra classes are confined to the temporary JVMs.

Each protocol's JSON Lines artifact starts with the client revision, CE
version, image digest, core JAR hash, fixture identity and default scope.
The next 30 rows cover five operations against each storage format for the
Java reference client, typed Go and raw Go. Each row records actual POF
frames, undecorated storage bytes and per-member application codec counts.
Matching POF requires zero hooks. Java storage must show the expected
conversion hooks. The independent Go driver rejects a protocol mismatch.

The last record lists the required passing tests, including
[`TestLiveOrderedIndexes`](#verifying-ordered-indexes). The runner requires
`TestLiveVectors` on every gRPC line except CE 14.1.2. Other checks include a separate
POF session whose Account reader expects a string for Java's Long property.
It must negotiate successfully and fail when reading a Java-written value.
The S3 test holds an uncached Java query of scores above ten after it has
read 11. Go waits for the full update event from a Java write of 12 before
releasing the query. Its detached result must still contain 11 and a new
query must return 12. This checkpoint controls the Java reference query.
It makes no claim about when a client publishes a view.

## Qualifying Binary key bulk writes

Use the pinned fixture and classpath setup in
[Reproducing the split-member checks](#reproducing-the-split-member-checks).
Run both protocols on an isolated cluster with the candidate or published
server artifacts. This test creates and destroys fresh randomly named caches.

```sh
for protocol in 0 1; do
  python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" --binary-put-all-only || exit 1
done
```

The [wire test](../../coherence/binary_putall_test.go) checks the public v1
request with default expiry and explicit zero. The [live test](binary_putall_live_test.go)
checks a string and a Binary key, two Binary keys, and an empty Binary key
paired with a string. Single-entry, ordinary string and individual writes
provide controls. A separate v0 connection compares every returned key and
value frame, including multiplicity, before direct reads by the original keys.

The standalone run requires every check to pass. It fails on servers
affected by [Coherence #255](https://github.com/oracle/coherence/issues/255).
In the ordinary split-member matrix only, three recorded `ConverterMap`
class hashes exclude the three affected v1 Java-storage batches. All
other checks run, including the same batches on POF storage and v0.
Unknown class hashes run the strict checks. The exception is confined
to the test launcher and has no effect on application traffic.

## Reproducing the split-member checks

Use JDK 21, Python 3, Maven and a checkout of the [shared Java TCK at the
S1 pin](https://github.com/oracle/coherence/tree/a2163b9e3d960a980196788d77a8d71c0c643625/prj/test/functional/grpc-client-tck).
Set `TCK` to that module's absolute path. Run from the Go repository root.
Use a classpath from one CE build for all modules.

```sh
live="$TCK/fixtures/live"
work="$(mktemp -d)"
mvn -f "$live/classpath.xml" -Dce.version=26.10 dependency:build-classpath -Dmdep.outputFile="$work/cp"
go -C test build -o "$work/driver" ./pof/driver
for protocol in 0 1; do
  python3 test/pof/interop.py "$live" "$work/cp" "$protocol" || exit 1
  (
    export GO_POF_TEST_PROTOCOL="$protocol"
    if [ "$protocol" = 0 ]; then
      export JAVA_TOOL_OPTIONS="-Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled=false"
    fi
    for raw in 0 1; do
      GO_POF_RAW="$raw" python3 "$live/run.py" --classpath-file "$work/cp" --skip-reference \
        --driver "Go-raw-$raw:v$protocol:$work/driver" || exit 1
    done
  ) || exit 1
done
```

[interop.py](interop.py) runs the live tests under the race detector. Its
[Java peer](KeyPeer.java) adds S1 key type 10001 to a temporary copy of the S2
mapping and retains S2's instrumented Account. It checks Java and Go edits,
bulk reads, key subscriptions and removal from either side. Separately,
`run.py` starts fresh split members, resets both sets of counters per
operation and inspects the stored logical Binary without decoding the value.
`GO_POF_RAW=1` uses the pinned Account frames without registering Account in Go.

To reproduce just the CI checks on a local Maven classpath, use the same
`live`, `work`, driver and classpath as above. Select CE 26.10 for this example.

```sh
export GO_TCK_COMMIT="$(git -C "$TCK" rev-parse HEAD)"
go -C test test -race -c -o "$work/pof.test" ./pof
for protocol in 0 1; do
  python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" --ce 26.10 \
    --test-binary "$work/pof.test" --driver "$work/driver" > "$work/v$protocol.jsonl" || exit 1
done
```

Local classpaths have no image digest. The archived CI reports identify
the official images. Joint peer rotation remains tracked by [S4](https://github.com/oracle/coherence/issues/219).

## Updating the fixture

Update the Java live pin and the checkout revision in the [workflow](../../.github/workflows/build.yaml) together with the offline Go loader.

Copy `prj/test/functional/grpc-client-tck/fixtures/pof/manifest.json` from the
approved Coherence CE revision unchanged into
[the test data directory](../../internal/pofvectors/testdata/manifest.json).
Update the Git commit, revision and SHA-256 in [the loader](../../internal/pofvectors/manifest.go)
together and review the example counts, type IDs, versions and property layouts.
Keep the generator in the shared Java project.

### Portable messaging

Use a v1 session with explicit format and messaging options. Register both application types and their
server-side POF IDs before opening the session. Each service uses that session's serializer, registry
snapshot and scope.

```go
session, err := coherence.NewSession(ctx, coherence.WithAddress(address),
    coherence.WithFormat("pof"), coherence.WithPOFMessaging(),
    coherence.WithPOFRegistry(registry))
if err != nil {
    return err
}
defer session.Close()
orders, err := coherence.GetNamedQueue[Order](ctx, session, "orders", coherence.Queue)
if err != nil {
    return err
}
return orders.OfferTail(ctx, order)
```

A cache-only POF session still declines messaging. The default session remains JSON. The additional
option requires POF and never negotiates a different format on rejection. Plain queues, paged queues,
deques, topic publishers, simple subscribers and unfiltered durable groups use typed values. Use
`int32` for Java Integer and `int64` for Java Long. `any` preserves those distinct types on reads.
A service can deserialize the value, so the server must also recognize any registered type. This is
not a binary pass-through guarantee.

A present message needs a decodable non-null value. Top-level nulls, opaque `pof.RawValue` messages,
POF subscriber filters and transformations are unsupported. A failed poll may already have removed an
element. A receive that fails decoding does not start automatic commits. Resolve a delivery from its
durable group and committed positions. The client does not replay the request.

The v1 [interop harness](interop.py) starts separate storage and proxy members with the standard
messaging configuration and the S2 Account registration. [PortableMessagingPeer.java](PortableMessagingPeer.java)
is shared with the Python messaging tests. [Go's test](messaging_test.go) exchanges Integer 1, Long 1,
false, an empty string and a Java v2 Account with a Go v1 reader. Java checks the changed balance
above 2^53 and retained currency. Separate topics in each direction use durable groups registered
before publication and verify every channel and position. The tests expect no TopicService on
14.1.2-0-10. They exercise queues on all five lines. Scoped integration tests exchange values with
a JSON session and verify that the POF session remains usable when the JSON session closes.

## Changed-endpoint failover

`interop.py --failover-only` keeps one real storage/NameService member alive
while replacing a storage-disabled gRPC proxy twice, each time on a different
port. The Go test uses the production `coherence:///` resolver and retains the
same four sessions and eight NamedMap/NamedCache handles across both changes.
It checks the discovered endpoint set, reads retained data after reconnect,
then verifies fresh key and filter events from an independent Java storage
writer. A listener removed before the first replacement must stay removed.
Both JSON/POF clients and Java/POF storage are covered on v0 and v1; protocol and
serializer selection must remain unchanged.

The default `--failover-stop graceful` closes the proxy's Coherence instance.
It requires the server correction for [Java #236](https://github.com/oracle/coherence/issues/236):
older servers incorrectly report surviving caches as destroyed during local
release. Clients must continue to honor genuine destruction. The strict orderly
mode passed all five qualified server publications used for local validation;
the current main CI target also runs it on both Go versions.

`--failover-stop abrupt` deliberately kills only the selected proxy process.
The compatibility workflow runs this separate endpoint-loss mode on every
supported stock server and Go version. Receipts distinguish the two planned
SIGKILL exits from normal exits and reject unexpected cleanup termination.
The modes use identical retained-handle, discovery, read and event assertions.

```bash
for protocol in 0 1; do
  python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" --failover-only || exit 1
done
```

The runner verifies every owned process has exited as expected and no PID or
output reader remains. This is proxy replacement coverage, not a snapshot,
event replay or mutation retry guarantee.
It complements the same-address scripted reconnect test, which deliberately
changes cache IDs to reject use of stale IDs.
