# Writing through a continuous view

Choose a write policy when opening the view. Each policy freezes its
predicate. The storage member checks the key scope during the write.

| Constructor | What can change |
| --- | --- |
| `NewWritableQueryCache` | The predicate may only depend on the key. Put and PutAll can insert missing keys in that scope. |
| `NewUpdatingQueryCache` | The current entry must exist and match the predicate. A new value can move an entry out of the view. Put and PutAll cannot create an entry or bring in an excluded entry. |
| `NewProposedQueryCache` | The proposed int32 or string must satisfy the value comparisons. A matching key may enter the view or stay in it. |
| `NewProposedRecordQueryCache` | Direct property comparisons check the exact serialized record. Optional key guards still run at the entry. |

Local reads catch up asynchronously. The updating policy uses the current
source entry even when a peer has just changed it.

```go
active, err := coherence.NewUpdatingQueryCache(ctx, source,
    filters.Greater(extractors.Identity[int32](), int32(0)))
if err != nil {
    return err
}
defer active.Close()
decisions, err := active.PutAll(ctx, []coherence.Entry[string, int32]{
    {Key: "a", Value: 0}, // an accepted update leaves this view
    {Key: "b", Value: 7},
})
```

Inspect the decisions even on error. PutAll validates every encoded key
and processor before dispatch. Duplicate wire identities fail locally.
Each row gets one guarded invocation in order under a shared deadline.
A false decision means the predicate rejected that row. If an invocation
fails, the returned prefix contains confirmed decisions only. The failing
row may have committed. Later rows are unsent. The batch has no rollback.

`InvokeViewFilter` combines an additional stateless predicate with the
frozen scope and checks both again on each present entry. `Clear`
performs guarded removals. It does not truncate the backing cache.
Concurrent additions can remain. A processor may omit results or return
a partial set before failing. Check the deployed proxy for
[Coherence #253](https://github.com/oracle/coherence/issues/253) before
relying on v0 failure reporting. A lost reply triggers reconciliation
without replay.

## Expiry

On key-guarded and current-value views, `Put`, `PutAll` and `PutReturning`
inherit the source cache's default. A nonzero default, including
`coherence.ExpiryNever`, returns `coherence.ErrGuardedExpiry` before
any entry is sent. Earlier versions silently ignored this default in
`Put` and `PutAll`. To request ordinary processor expiry explicitly,
pass zero to `PutWithExpiry`, `PutAllWithExpiry` or `PutReturningWithExpiry`.

The stock conditional processor tests the predicate and changes the value
in one invocation. It cannot set an explicit timer or guarantee that a
previous absolute expiry survives. A separate cache put could overwrite
an intervening change. Go never follows the guarded operation with one.

## Checking proposed values

```go
scope := filters.And(filters.Equal(extractors.Key[string](), "quota"),
    filters.Between(extractors.Identity[int32](), int32(0), int32(10)))
quotas, err := coherence.NewProposedQueryCache(ctx, source, scope)
if err != nil {
    return err
}
defer quotas.Close()
applied, err := quotas.Put(ctx, "quota", 7)
```

Use a homogeneous map of int32 or string values. Proposed values are
non-null. Supported identity comparisons are equality, inequality,
ordered comparisons, intervals and nonempty In sets. Or and Any can group
simple equality, inequality, ordered and In comparisons on the proposed
value. Combine these tests with AND and optional key predicates. Set
operands are copied at construction. String order follows Java UTF-16. Properties, mixed key/value
OR and arbitrary predicates fail at construction.

A missing, mapped-null, excluded or matching entry may receive a valid
value. PutAll copies and validates every proposed scalar before sending
a processor. An out-of-scope value fails the entire preflight with
`ErrViewProposal`. Each key is checked inside its own processor. A
rejected key reports false. Remove tests presence and the full current
predicate. The local view catches up asynchronously.

Puts do not depend on the prior value. A racing writer may replace
your accepted value. A lost reply can follow a successful mutation.
Only the confirmed prefix is returned on failure, with no replay or
rollback. The proposed-value API does not support arbitrary processors or
transactions across keys.

## Checking proposed records

Use a homogeneous map of structs. For example, a JSON product with
`rank` (int32) and `owner` (string) can be checked as follows.

```go
scope := filters.All(
    filters.Equal(extractors.Extract[string]("owner"), "Ada"),
    filters.Between(extractors.Extract[int32]("rank"), int32(10), int32(20)))
products, err := coherence.NewProposedRecordQueryCache(ctx, source, scope)
if err != nil {
    return err
}
defer products.Close()
accepted, err := products.PutWithExpiry(ctx, "sku", product, time.Minute)
```

JSON uses direct exported fields and their JSON names. Use string or
int32 fields (optionally pointers). Custom record marshalers, type
aliases in the JSON object, chains, methods and int64 comparisons are
outside this contract. For a registered POF record on **POF storage**
use a single binary index per extractor, for example
`extractors.Pof[int64](1)`. Match the registered Java field type with
string, int32 or int64. A compact integer takes the declared width.
Keep the same schema on all participants.

String comparisons use UTF-16 order. Missing, omitted, null and
incompatible fields fail admission even for inequality. All compared
fields must participate. The server checks optional key conditions at
execution time. An eligible replacement can enter the image even when
the previous value was null or outside the predicate.

## Expiry on proposed writes

`Put` and `PutAll` inherit the source cache's default expiry. Use
`PutWithExpiry` to override it. Zero selects ordinary server expiry,
`coherence.ExpiryNever` disables expiry, and positive durations follow
single-put limits. A positive duration below one millisecond rounds up.

For a nonzero expiry, the predicate must depend only on the proposed
value. Go validates the frozen bytes and sends one Put per entry with
that expiry. When the server must also test a key condition, the
conditional processor cannot set a requested TTL in that same operation.
An explicit or inherited nonzero TTL then returns
`coherence.ErrGuardedExpiry` before dispatch. There is no separate expiry
request that might affect a concurrent writer's replacement.

## Local nullable reads

On the full view, use `value, present, err := view.Lookup(key)` when the
zero value is meaningful. A null mapping yields a nil pointer with
`present == true`. Use `view.NullableSnapshot()` for a detached map of
pointers from one committed image. Both calls fail while the view is
recovering or closed. The original `Get` and `Snapshot` continue to return
the zero value for null. These local reads never fetch the source.

## Making a writer permanently read-only

Call `writer.MakeReadOnly()` to stop admitting writes through that view,
including copies of the writer. The call is idempotent. `writer.IsReadOnly()`
reports the restriction. It survives a gap and reload. There is no inverse
operation. Open a new writer if you need a separate writable view.

The transition keeps the current image, readers, change subscriptions
and indexes active. Later mutations, including processors and clear,
return `coherence.ErrViewReadOnly`. Calls that have already passed write
admission may finish, including the rest of an admitted batch. The call
does not wait for them, cancel them or roll them back. A proposal still
being validated must pass write admission again before dispatch.

Use `writer.View()` for a read handle when other users of the same writer
should keep writing. Use `Close()` to retire the whole view. The restriction
applies only to this writer and its aliases. Independent views and direct
access to the backing map retain their own permissions.
