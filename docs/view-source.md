# Bulk operations on continuous views

A source operation submits a fresh request to the backing cache. It intersects
the operation with the membership predicate frozen when the view opened.
A projected view uses the original source values. A local change or projection
index can therefore show an earlier state.

## Switching between local keys and values

Use `full.ToKeys(ctx)` to replace a full continuous query cache with a
`ContinuousKeySet`. Use `keys.ToValues(ctx)` for the reverse direction.
The new handle keeps the backing map, the original serialized predicate and
all configured limits. Values count toward the resident byte limit when
switching back to a full image. The caller closes the returned handle.

The original stays subscribed while the client registers independent
listeners and reconciles a new scan. Budget for two concurrent images during
this interval. The context bounds preparation. On success the returned
handle has a higher generation and its own lifetime. The old handle closes
and its change streams and indexes retire. Subscribe and build indexes on
the returned handle to observe the new generation. Already admitted writes
follow their existing lifetime rules. Switching from a writer's read-only
image also closes the writer.

If opening fails, the original handle stays in its own lifecycle. A close,
interrupted generation or competing successful replacement prevents a
stale handover. Only a single attempt can succeed for any original handle.
There is no continuous event history between handles. Projected and
server-extracted views keep their own result types and have no mode switch.

## Reading a keys-only view

```go
rows, err := members.GetAllFromSource(ctx, []string{"a", "b", "a"})
if err != nil {
    return err
}
for _, row := range rows {
    if row.Value == nil {
        fmt.Println(row.Key, "is mapped to null")
    } else {
        fmt.Println(row.Key, *row.Value)
    }
}
```

Results follow first request order and coalesce repeated serialized keys.
Missing keys and nonmembers have no row. The lookup bypasses local fronts
and leaves the keys-only image unchanged. Like repairs, it queries up to
256 keys at a time under one deadline. If a key cannot be embedded safely
in a restriction, the client uses one filtered scan and retains only
requested matches. A failed chunk, close or generation change discards
the entire answer. Concurrent writes may be visible between chunks.

## Aggregating source rows

`AggregateViewFilter(ctx, view, extra, agg)` applies a stateless predicate
in addition to the view predicate. `AggregateViewKeys(ctx, view, keys, agg)`
uses one server-side key restriction. Empty keys select nothing. Repeated
keys contribute once. For JSON only strings, booleans and int32 keys are
eligible for that restriction. POF uses validated key frames.
Unrepresentable restrictions fail locally. Splitting the reduction or
aggregating all view members would change its meaning.

## Invoking processors

`InvokeViewKeys[K, V, R](ctx, writable, keys, processor)` checks presence
and the frozen key predicate with each entry on the server. It rejects
duplicate targets. Empty input does no work. Each reported result has a
key and a nullable value. Conditional processors may omit rows. Neither
a null nor a missing result confirms that a change was applied.

Check the returned error even when rows are present. A failure can follow
successful results and committed writes. On an uncertain outcome the view
withdraws the admitting generation for reconciliation. No operation is
replayed. Closing a view does not cancel already admitted writes. Use the
caller's context to bound them. Older v0 proxies can end a failed invoke
stream successfully. Use a proxy with the
[terminal error fix](https://github.com/oracle/coherence/issues/253) for
reliable failure reporting. The fix provides no rollback.

## Previous values on guarded writes

Use `PutReturning(ctx, key, value)` or `RemoveReturning(ctx, key)` on a writable,
updating or proposed view to get a `ViewWriteResult[V]`. Check the error first.
One entry processor tests membership and captures the previous value before
applying the mutation under the same entry lock. The local image may lag.

| Applied | PreviousPresent | Previous | Meaning |
| --- | --- | --- | --- |
| false | false | nil | Guard rejected the operation |
| true | false | nil | New mapping, or an accepted proposal replaced an excluded mapping |
| true | true | nil | Previous member held a mapped null |
| true | true | non-nil | Previous member had this value |

A raw POF binding preserves a present null frame. A proposal outside the
admission rule returns `ErrViewProposal` before dispatch. The current-entry
policy and removals require a matching existing entry. No excluded value
is returned. A missing, malformed or failed response can follow a committed
write. Discard the result on error. The client reconciles a lost response
without replay or rollback.

Returning puts reject a nonzero source expiry or explicit nonzero expiry
with `ErrGuardedExpiry` before dispatch. Use
`PutReturningWithExpiry(ctx, key, value, 0)` to select storage expiry explicitly.
The entry processor cannot atomically set a custom TTL. Existing boolean
key and current-entry writes keep storage expiry semantics. A pure proposal
without a key condition still supports nonzero expiry through the boolean
`Put` and `PutWithExpiry` methods.

## Related operations

Use [scoped writes](scoped-writes.md) to update existing matches, apply
guarded puts in bulk or clear a selection. Value-dependent admission
uses the current stored value. Setting a specific expiry still requires
a processor that checks the predicate and sets expiry in one operation.

[Local selection](local-view-selection.md) covers subscription filters,
source and projection indexes, ordered reads and their reset behavior.
These operations use the committed image. They do not query the server.

## Local multi-key reads

Use `view.GetAll(keys)` on a full, projected or extracted image to read a
subset of a single local commit. This call accepts no context and sends no
RPC. It returns detached entries in first-request order, coalescing repeated
serialized identities. Missing keys have no row and a mapped null has a nil
value. A decoding failure discards the whole result. A later commit can
become visible while the caller decodes the captured image.

Keys-only views have no resident values. Their `GetAllFromSource(ctx, keys)`
continues to perform a fresh filtered read.

## Filtering a keys-only view at the source

Use `StreamKeysFromSource`, `StreamEntriesFromSource` or
`StreamValuesFromSource` on a continuous key set to query current source
rows. Each iteration sends one query combining the view's frozen predicate
with an additional stateless filter. Pass `filters.Always()` to include
the whole view scope. The service may already have changes that the local
image has yet to receive. None of these reads populates the local view
with values.

For a source with int32 values, this reads matching entries in ascending
value order on a server qualified for sorted queries.

```go
positive := filters.Greater(extractors.Identity[int32](), int32(0))
order := coherence.OrderBy(extractors.Safe[int32](true))
for row, err := range members.StreamEntriesFromSource(ctx, positive, order) {
    if err != nil {
        return err
    }
    fmt.Println(row.Key, *row.Value)
}
```

Key queries are unordered. Entries and values accept at most one
`OrderBy`. Equal ranks have no guaranteed relative order. A mapped null
yields a nil value pointer. A transport error can follow rows you already
received. Breaking the loop cancels that query. A gap, close or mode change
interrupts the iterator and later generations do not resume it.
