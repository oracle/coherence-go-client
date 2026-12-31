# Bulk operations on continuous views

A source operation submits a fresh request to the backing cache. It intersects
the operation with the membership predicate frozen when the view opened.
A projected view uses the original source values. A local change or projection
index can therefore show an earlier state.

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
