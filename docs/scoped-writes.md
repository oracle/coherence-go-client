# Writing through a continuous view

Choose a write policy when opening the view. Each policy freezes its
predicate. The storage member checks the key scope during the write.

| Constructor | What can change |
| --- | --- |
| `NewWritableQueryCache` | The predicate may only depend on the key. Put and PutAll can insert missing keys in that scope. |
| `NewUpdatingQueryCache` | The current entry must exist and match the predicate. A new value can move an entry out of the view. Put and PutAll cannot create an entry or bring in an excluded entry. |
| `NewProposedQueryCache` | The proposed int32 or string must satisfy the value comparisons. A matching key may enter the view or stay in it. |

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

These operations use the processor's normal storage expiry semantics.
The stock conditional processor has a predicate and a value but no
per-entry TTL. Touch cannot install an arbitrary expiry. A separate
cache put with TTL cannot enforce the same view guard in that atomic
step. The view therefore offers no per-call expiry or guarantee of
preserving the old absolute expiry. Use a storage-side processor with
explicit expiry semantics if a deployment requires that contract.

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
ordered comparisons and intervals, combined with AND and optional key
predicates. String order follows Java UTF-16. Properties, mixed key/value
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
rollback. This API offers no per-write expiry, arbitrary processors
or transaction across keys. Do not issue a separate expiry change
assuming it will still apply to the same value.
