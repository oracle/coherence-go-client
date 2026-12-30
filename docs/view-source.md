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

## Other Extend operations

A value-based write needs an atomic rule for entries moving into or out
of scope. Clearing a backing cache would also remove excluded keys. Expiring
a write requires an entry processor or server operation that checks the
guard and sets expiry on that same entry. These calls provide none of those
additional contracts. For filtered local changes a subscriber must classify
both old and new membership and handle resets. Existing local indexes track
exact or ordered projected values for one generation. Adding arbitrary
extractors would need a separate budget and rebuild policy.
