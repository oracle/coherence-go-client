# Selecting changes and rows locally

A continuous view holds one committed image. `SelectOrdered` runs against
a detached copy of that image. Pass a predicate, a comparator, or nil
for either. Comparator ties use serialized key order. A nil comparator
returns all matching rows in that same key order.

```go
// For a *coherence.ContinuousQueryCache[string, int32].
positive := func(_ string, v *int32) bool { return v != nil && *v > 0 }
rows, err := view.SelectOrdered(positive,
    func(a, b coherence.Entry[string, *int32]) int {
        return cmp.Compare(*a.Value, *b.Value)
    })
```

Read the results after checking err. Neither callback should modify its
arguments. Source and projected views both support `Index(maxBytes)` with
exact session-frame equality. Use `Keys(nil)` for null and `RangeKeys`
for an ordered scalar range. The budget charges the serialized key and
value per row. A gap retires the index. Wait for a new ready generation
and build a new index explicitly.

## Watch a selection

All three view shapes offer `ChangesForKey(ctx, key, maxPending, maxBytes)`.
The key is serialized when iteration starts. Only that identity and the
synchronization and reset markers consume queue space. `ChangesWhere`
accepts a deterministic local predicate. For a keys-only view it takes
just the key. For a value or projected view it takes the key and a pointer
to a value, including nil for a present null.

```go
for change, err := range view.ChangesWhere(ctx, positive, 1024, 1<<20) {
    if err != nil {
        return err
    }
    // Apply inserts, updates and deletes to a local selection.
    // Discard it on ViewReset. Wait for ViewSynchronized before using it.
    fmt.Println(change.Kind, change.Generation)
}
```

An update entering the selection arrives as an insert, one leaving it
as a delete. Updates outside it are suppressed. Local predicates run
on the consumer outside the publication lock and use detached arguments.
Their queue must fit the unfiltered image and synchronization marker,
even for a selective predicate. A slow consumer can overflow independently.
Break or cancel to unsubscribe. Each read can observe a later committed
generation. Use a source query for a fresh server result.
