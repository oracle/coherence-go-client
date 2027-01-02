# JSON Long and Double aggregators

The explicit `LongMin`, `LongMax`, `LongSum`, `DoubleMin`, `DoubleMax`,
`DoubleSum` and `DoubleAverage` factories support JSON and POF sessions.
JSON requires the server aliases delivered by
[Coherence #264](https://github.com/oracle/coherence/issues/264).

```go
sum, err := coherence.Aggregate(ctx, cache,
    aggregators.LongSum(extractors.Extract[int64]("balance")))
// sum is *int64; nil means no non-null extracted values.
```

Use these factories when Java primitive arithmetic is intended. `LongSum`
wraps on signed 64-bit overflow; floating inputs are converted with Java
`longValue()`. Long results retain all 64 bits. Double results use `float64`
and retain signed zero, NaN and infinities. The decoder recognizes Java's
quoted nonfinite doubles only at known Double result positions, including
nested Priority, Composite and GroupBy controls. Ordinary application strings
remain strings. Groups with nullable values should use nullable result bindings.
Known result shapes are validated before application result decoders run.

The existing `Sum` and `Average` factories still return decimal results.
The explicit primitives are one-shot aggregators in JSON. With POF,
[maintained long sum](session-transport.md#maintain-an-aggregate) is also
available on compatible gRPC and Extend services.

There is no version-label gate, automatic retry, serializer fallback or
substitution with a decimal aggregator. A server missing the JSON aliases
returns its normal error. Every storage owner must be compatible with the
requested operation. Successful proxy negotiation alone is insufficient.

The server alias delivery was independently qualified on these exact published
snapshots. Public API qualification uses the same five publications across
v0/v1, JSON/POF and Java/POF storage:

| CE line | Qualified core publication |
| --- | --- |
| 14.1.2 | `14.1.2-0-11-20261231.182854-59` |
| 15.1.1 | `15.1.1-0-7-20261231.181250-66` |
| 26.1 | `26.1.0-0-1-20261231.182119-69` |
| 26.10 | `26.10.1-20261231.183426-73` |
| Main | `27.01-20261231.182457-96` |

Arithmetic follows the deployed Java implementation. For example, on the
qualified CE 14.1.2 and 15.1.1 classes, `DoubleMin` of positive infinity alone
returns `Double.MAX_VALUE`; the qualified newer classes return positive
infinity. Go preserves that result. The alias change does not correct or
normalize Java arithmetic. Unknown deployments must be qualified separately.

V0 represents a null JSON result with the framed JSON `null` value. V1 may
return an empty payload in a typed `BytesValue`; Go accepts that as scalar null
only after the matching response completes. Missing or malformed response
envelopes and malformed numeric values remain errors.
