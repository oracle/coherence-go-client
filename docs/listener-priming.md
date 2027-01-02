# Priming key listeners

Call `SetPriming()` before adding a listener. Each successful add requests the current mapping, including a repeated add for an already subscribed key. A subsequent change is delivered once per matching listener on that handle for each incoming notification. User callbacks still run on a worker. A successful acknowledgement can return before the callback runs.

```go
listener := coherence.NewMapListener[string, int32]()
listener.SetPriming()
listener.OnUpdated(func(event coherence.MapEvent[string, int32]) {
    if priming, _ := event.IsPriming(); priming {
        // Inspect event.Key() and event.NewValue() here.
    }
})
keys := filters.InKeySet(filters.Always(), "first", "second")
if err := m.AddFilterListener(ctx, listener, keys); err != nil {
    // RemoveFilterListener with the same listener and keys also removes
    // any registrations acknowledged before a later key failed.
    return err
}
return m.RemoveFilterListener(ctx, listener, keys)
```

Use `AddKeyListener` for one key. For a set, use an outer `InKeySet` with `Always()` or a nil predicate. Keep the same filter instance for removal. A predicate inside a priming key set could be lost in proxy conversion, so other predicates, nested selectors and unrestricted priming fail locally. Ordinary filter listeners retain their existing rules.

The client validates the keys and rejects duplicate encoded identities before subscribing. An empty set does nothing. Each key has its own acknowledgement under the call deadline. A failure can leave earlier keys active. Removal affects only that set's registrations. The same listener can also have a direct subscription or belong to another set. Priming can promote a lite subscription to full. A full subscription retains full payloads across recovery until its last owner leaves. On stock CE 26.10, priming the ordinary route can suppress old values on later updates. Go keeps the ordinary listener active and requests each prime separately, on a temporary gRPC stream or a private Extend connection. The add waits for both the matching prime and its acknowledgement. Other updates on that temporary subscription are ignored. A timeout can therefore fail the add even if the proxy acknowledged it.

A priming notification is an update. Check `IsPriming()` independently of `IsSynthetic()`. An empty new value alone cannot distinguish an absent mapping from a mapped null. Use `Lookup` for a separate current presence check. The data can change between the event and the lookup.

On recovery the client requests priming for the remaining owners. The gRPC v1 synchronous request flag does not guarantee server scheduling or make user callbacks synchronous. Initial values and concurrent updates can race across streams or connections. See also [Extend listener recovery](session-transport.md#observe-changes-over-extend). Priming refreshes current state and offers no durable replay, multi-key snapshot or exactly-once guarantee across disconnects.

Event filter masks are checked on the final encoded JSON controls, including custom encoders and nested event transformers. `MapEventFilter` and `CacheEventFilter` require a nonzero integer using only the six supported event bits. `CacheEventFilter` also requires its natural/synthetic origin mask to use the existing two origin bits. Invalid masks fail before registration or dispatch. These subscription masks are separate from the synthetic and priming flags on incoming events.
