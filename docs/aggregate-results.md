# Choosing aggregate result types

## Java decimal arithmetic

On a POF session, use a BigDecimal extractor with `aggregators.DecimalMin`,
`DecimalMax`, `DecimalSum` or `DecimalAverage`. For example, given a map of
`pof.BigDecimal` values, the following reads the exact sum.

```go
total, err := coherence.Aggregate(ctx, prices,
    aggregators.DecimalSum(extractors.Identity[pof.BigDecimal]()))
if err == nil && total != nil {
    amount := total.Rat()
    fmt.Println(amount.String(), total.Scale)
}
```

`pof.BigDecimal` describes a stored value, including its encoded width.
A non-null result is a `pof.Decimal` with a coefficient and scale. A
selection with no non-null numbers returns nil. The service computes
the mean with its Java rounding policy. The default for a sum with scale
zero rounds one third to 0.33333333. Equal values can have different
scales, so avoid relying on the scale of a particular tied operand.
Results must fit the server's POF decimal encoding.

These four methods require POF and reject JSON before dispatch. Stock
JSON lacks the decimal extrema aliases. Existing `Sum` and `Average`
continue to return `big.Rat`. A primitive numeric attribute can be
converted via Java double arithmetic, so use decimal storage end to end
when the coefficient must remain exact.

## Nullable and grouped results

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

The client captures known aggregate result contracts from the final encoded
request before waiting for readiness or dispatching. This includes custom JSON
encoders that emit built-in aggregate aliases. Composite lengths, nested group
containers and reducer key selections are checked before application result
decoders run. The call also owns its declared result bindings, so subsequent
changes to a control do not change an in-flight result contract. Unknown
application aggregate aliases retain their custom result handling.

## Dynamic JSON values and processors

Use `coherence.WithJSONNumbers()` when opening a session to decode bare
numbers into `json.Number` wherever a JSON value has an `any` destination.
This includes nested fields, cache and messaging values, and single, composite
and streamed processor results. The option preserves the received digits
for small integers, fractions and exponents too. Use `Int64()` and check the
error before using a value as an integer.

Without this option the usual `encoding/json` conversion to `float64` can
make 9007199254740992 and 9007199254740993 equal. A concrete `int64`
destination keeps both exact under either setting. POF, key identity, typed
fields and the aggregate-specific rules above are unchanged. No option
can restore digits that were rounded before the reply was serialized.

### Wide numbers inside typed containers

For an aggregate projection into `map[string]any`, a struct with an `any`
field or a slice of such values, interface fields use the same aggregate
number policy as a standalone `any`. A bare integer outside the safe range
is a `json.Number`. Decode into a concrete `int64` when the field's type is
known. A custom JSON or text decoder owns the representation it returns.
This behavior is independent of the session option for ordinary reads.
