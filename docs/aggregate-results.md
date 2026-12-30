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
