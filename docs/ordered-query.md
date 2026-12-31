# Order a filtered query locally

Use `QueryEntriesBy` for a scalar key, scalar value or direct struct field.
The server evaluates the predicate. The client reads the complete result
before ordering detached entries. For example, given a `NamedMap[string, int32]`,
the following returns the highest matching values first.

```go
limits := coherence.QueryLimits{MaxRows: 500, MaxBytes: 1 << 20}
id := extractors.Identity[int32]()
rows, err := coherence.QueryEntriesBy(ctx, m, filters.Greater(id, 10), limits, id, false)
```

The supported scalar types are `int32`, `int64` and `string`. Strings sort by
Java UTF-16 code units. Nulls sort first ascending and last descending.
Use `QueryEntriesOrdered` with a read-only entry comparison for other orders.
The callback chooses null placement. It runs synchronously after the query
succeeds, and cancellation cannot interrupt a callback already executing.
Ties in either direction use ascending serialized key bytes. A nil comparison
uses those bytes alone.

Both limits must be positive. Each accepted entry counts once and costs the
length of its original key and value frames. Allow additional memory for
decoded values, sorting and transport. Exceeding either limit returns
`ErrQueryLimit`. Errors and cancellation discard the entire result.

Use `StreamEntries` with `OrderBy` for server-side value ordering and
incremental delivery. The local APIs make one filtered query. They do not
sort individual pages, establish a snapshot or implement paging anchors.
