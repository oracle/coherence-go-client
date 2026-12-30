# Writing through a continuous view

Choose a write policy when opening the view. Both policies freeze the
predicate and check it on the storage member as part of the processor.

| Constructor | What can change |
| --- | --- |
| `NewWritableQueryCache` | The predicate may only depend on the key. Put and PutAll can insert missing keys in that scope. |
| `NewUpdatingQueryCache` | The current entry must exist and match the predicate. A new value can move an entry out of the view. Put and PutAll cannot create an entry or bring in an excluded entry. |

Local reads catch up asynchronously. The storage member decides using
the current source entry even when a peer has just changed it.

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
