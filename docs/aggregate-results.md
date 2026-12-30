# Choosing aggregate result types

A grouped result has one entry per group, even when a group key or child
result is null. Java JSON may omit a null field. Go rejects the whole reply
if a missing or null field would become a concrete zero value. This keeps a
null group separate from a group named 0, false or the empty string.

For a nullable grouping property, use an extractor such as
`extractors.Extract[any]("department")` with `aggregators.GroupBy`. Test the
key for nil before converting it. For a nullable sum per group use
`aggregators.Composite(aggregators.Count(), aggregators.Sum(amount))`
inside `GroupBy`. The second element can be nil. Standalone aggregates can
already return a nil pointer.

JSON aggregates with dynamic results retain integer tokens outside the safe
range of −(2⁵³−1) through 2⁵³−1 as `json.Number`. This includes nested
lists, maps and group keys. Check the error from `Int64()` before using the
number. Smaller integers, fractions and exponent tokens continue to use
`float64`. Tuple key numbers always use `json.Number`. A concrete `int64`
extractor is preferable when the type is known. Arithmetic wrappers use
`big.Int` or `big.Rat`. Ordinary JSON cache reads retain their existing
decoding rules.

POF preserves boxed numeric types. When a proxy has converted a Java
Integer and Long to the same JSON token, the original width is unavailable.
Use POF throughout for width-sensitive data.

## Reusing POF reducer keys

Use `pof.BinaryKey` for a Binary key and `pof.FloatKey` for a boxed Float
or Double negative zero or NaN. Mixed reductions with an `any` key return
the same comparable types as key streams. This applies to Reduce and
Reducer, including children of Priority, Composite and GroupBy. Binary
values and group labels retain their ordinary result types.

Go verifies the embedded key against the session binding. A reducer
materializes a new result map on the server. If a Java writer has already
normalized a key, the original storage bytes are unavailable in that map.
Use an entry stream when the stored representation matters.

For `AggregateKeys` and `AggregateViewKeys`, every decoded reducer key must
belong to the explicit selection. A subset is valid, including no rows.
Duplicate or unexpected rows fail the entire operation. The check follows
the same reducer across groups, and independent composite children may
each report a key. Filter-only aggregates still reject duplicate rows.
