# Budgeting a selective subscription

Use `ChangesSelected` for a consumer that needs only a small part of
the image. The same API is available on full, projected and key-only
views. Key-only predicates receive the context and key.

```go
limits := coherence.SelectionLimits{
    MaxStaged: 1001, MaxStagedBytes: 4 << 20,
    MaxPending: 32, MaxBytes: 64 << 10,
}
match := func(ctx context.Context, id string, p *Product) (bool, error) {
    return p != nil && p.InStock, ctx.Err()
}
for change, err := range products.ChangesSelected(ctx, match, limits) {
    if err != nil {
        return err
    }
    applyChange(change)
}
```

The first queue stages the source replay and later commits. Size it for
the full image and its synchronization marker. Each subscription has
one worker. It tests the old and new sides independently on detached
copies, outside the view lock. Return promptly when the context ends.
An entry that stops matching produces a delete with only the old value.
An entry that starts matching produces an insert with only the new value.

The delivery queue charges only selected events. Both queues charge each
marker as one item and each event for its encoded key and included value
frames. The limits exclude the item currently being evaluated or consumed.
A gap clears both queues and cancels the in-flight predicate. Discard prior
state on reset and wait for synchronization after the replacement replay.
Predicate errors and overflow terminate just this subscription. A caller
that needs to stop consuming should break or cancel its context.

For a single key use `ChangesForKey`. For a predicate evaluated on the
consumer with a single source queue, use `ChangesWhere`.
