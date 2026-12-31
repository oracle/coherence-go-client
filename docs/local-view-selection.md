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

## Reuse a value filter

`SelectLocal` takes a single committed image of a full, projected or
extracted view. It reads the resident values, including mapped nulls.
It never sends a query or creates an index. A projection is already
materialized, so predicates apply to its result type.

```go
// For a *coherence.ContinuousQueryCache[string, int32].
id := extractors.Identity[int32]()
scope := filters.Or(filters.IsNil(id), filters.Between(id, 10, 20))
rows, err := coherence.SelectLocal(view, scope, true)
```

The final argument requests ascending order when true and descending
order when false. Null comes first in ascending order and last in
descending order. Equal values always use ascending serialized-key
order. Strings follow Java UTF-16 code units, and Boolean `false` sorts
before `true`. Supported exact types are `bool`, `int8`, `int16`, `int32`,
`int64` and `string`. The identity extractor and literals must match the
exact value type; named numeric types and mixed widths are unsupported.

Use `Always`, `Never`, equality and ordered comparisons, `Between`
with endpoint options, `In`, `IsNil`, `IsNotNil`, and the usual logical
combinations. An empty membership list matches nothing.
A null value matches `IsNil` and `NotEqual` to a non-null operand.
Ordered comparisons exclude null. Unsupported filters, including key and
property extractors, return a local error. Choose an explicit source
query for a keys-only view or for server-side evaluation.

`filters.CompileLocal[int32](scope)` returns a reusable function of
`*int32`. It snapshots its operands and validates every branch, including
those that could short-circuit. The limits are 64 levels and 65,536
filter occurrences plus membership values combined. A compiled function
can also be used as the residual predicate of `SelectIndexed`.

The application owns each local index it opens. Closing a view retires
its local indexes. A backing index installed explicitly with
`coherence.AddIndex` is shared with other clients and survives local
detach. Coordinate its removal with those clients before calling
`coherence.RemoveIndex`.

## Filter and order by key or field

Use `SelectLocalEntries` to filter and sort a detached image of a full,
projected or extracted view. The filter sees the resident values. It cannot
inspect source fields that a projection discarded. The call scans the local
image once and sends no cache request.

For a view of records with string keys and an exported int32 field tagged
`json:"score"`, select the two requested keys with positive scores and
show the highest score first.

```go
key := extractors.Key[string]()
score := extractors.Extract[int32]("score")
scope := filters.And(filters.In(key, []string{"a", "b"}), filters.Greater(score, 0))
rows, err := coherence.SelectLocalEntries(view, scope, score, false)
```

* Use Key for the entire scalar key, Identity for a scalar value or Extract
  for an exported struct field path such as `child.score`. Each step must
  be a direct field. Field names use the JSON tag, falling
  back to the Go name, even for POF sessions. Selection reads the decoded
  struct. Missing encoded properties therefore use the decoded field value.
  Parent fields may be structs or pointers to structs. Paths and nested
  chain wrappers each have a 64-step limit. `Universal("child.score")`
  instead selects a literal dotted field tag. Unknown or ambiguous names,
  ignored or embedded fields, maps, slices, methods and POF indexes are
  unsupported.
* Selectors use the exact scalar types above. Fields can also be pointers
  to these types. Strings compare in Java UTF-16 order. Null sorts
  first ascending and last descending. Ties always use ascending serialized
  key order.
* A missing key contributes no row. A mapped null keeps its key. Its
  properties, nil parent pointers and nil scalar fields compare as null. IsNil and NotEqual
  to a non-null scalar match null. Ordered comparisons and In do not.
* Use the comparisons, membership, ranges, null tests and logical groups
  supported by filters.CompileLocal. All branches are checked before
  reading rows, up to 64 levels and 65,536 filter occurrences and membership
  values combined. An unavailable or closed view returns an error.

For an existing property index, pass the function returned by
`filters.CompileLocalEntry[K, V](scope)` to `coherence.SelectIndexed`
as the residual predicate. That call uses the index ranges for ordering.
The scan above neither creates nor requires an index. Changing a returned
row does not update the view or the backing cache.

These selectors operate on decoded local values. They do not add serializer
types, remote property support or proposed-write admission rules. In
particular, the POF codec's existing primitive subset is unchanged; a local
projection must still round trip through its configured serializer. General
collection predicates and indexed POF navigation remain outside this compiler.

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

## Multiple property indexes

Use `IndexBy` on a full-value view to maintain several independent
properties without opening another subscription. For example, given a
view of products keyed by SKU, a price index can select a price interval.

```go
prices, err := coherence.IndexBy(ctx, products,
    func(_ context.Context, p *Product) (*int32, error) {
        if p == nil {
            return nil, nil
        }
        return &p.PriceCents, nil
    }, 1<<20)
if err != nil {
    return err
}
defer prices.Close()
lo, hi := int32(100), int32(500)
rows, err := coherence.SelectRange(prices, &lo, &hi, true, false,
    func(_ string, p *Product) bool { return p.InStock })
```

`Keys` tests exact session encoding, including `Keys(nil)` for a null
extraction. `RangeKeys` and `SelectRange` use ascending Go order, skip
nulls and break ties by encoded field and key. Selection sees detached
rows from the same image as the range. The optional predicate runs on
the caller. These queries do not touch a server index.

Use a deterministic, cancellation-aware extractor. It runs on detached
values outside the view lock, initially on the caller and subsequently
on the view worker. Never wait for the worker or close the view from an
extractor. If the committed image changes while building the index,
construction can return `ErrViewUnavailable`.

Each limit covers the encoded key and extracted value per row. Pending
updates have a separate staging allowance of the same size. An extraction
error or overflow retires the affected index only. Losing the view
generation retires every index. Recreate indexes explicitly after recovery.

## Intersecting property ranges

Use `IndexByJavaString` for a string field compared with Java
`String.compareTo`. For example, U+10000 sorts before U+E000 in UTF-16
and after it in Go. Both sorting and endpoint searches use the selected
order. The default `IndexBy` still uses Go order.

```go
brands, err := coherence.IndexByJavaString(ctx, products,
    func(_ context.Context, p *Product) (*string, error) {
        if p == nil {
            return nil, nil
        }
        return &p.Brand, nil
    }, 1<<20)
if err != nil {
    return err
}
defer brands.Close()

brand := "Acme"
items, err := coherence.SelectIndexed(
    func(_ string, p *Product) bool { return p.InStock },
    coherence.IndexRange(prices, &lo, &hi, true, false),
    coherence.IndexRange(brands, &brand, &brand, true, true))
```

Each condition copies its bounds. Selection intersects encoded keys from
one committed image and returns detached source entries in the first
range's order. A nil predicate keeps every match. All conditions must
refer to live property indexes on that view. Ranges exclude nulls.
For null equality use `index.Keys(nil)`. A cold directory can require
a temporary copy of every bucket in that index. Later calls copy only
buckets in the requested interval.
