# Near-cache freshness and trigger ownership

## Selecting a read policy

| Requirement | Go choice | Consequence |
| --- | --- | --- |
| Read the current remote value on every lookup | Omit the near cache | A lookup costs a round trip. |
| Keep hot entries and accept event propagation delay | `ListenAll` | Full updates refresh residents. A delete evicts. |
| Evict on observed changes without transferring full values | `ListenAllInvalidate` | The next miss reads remotely. Use an entry or byte limit. |
| Track only keys in use | `ListenPresent` or `ListenAuto` | Registration must be acknowledged before a cold fill. |
| Keep immutable versions locally without entry listeners | `ListenNone` on an independent reader | Peer changes may remain invisible for the local TTL. |

Independent typed and encoded readers default to invalidation. Choose a local TTL
to bound residence and an entry or byte limit to bound space. A capacity
limit alone gives no time bound. A local TTL is measured from a local fill
or refresh. It cannot reveal the remaining remote lifetime. An old reply
already in flight can otherwise refill a key after it changes.

The front fences fills across overlapping local writes. For listener gaps
it clears or bypasses the affected state and waits for registration before
caching again. Acknowledgement establishes the new subscription. It does
not replay changes during the gap. See the [fill tests](../coherence/near_fill_test.go)
and [present-key tests](../coherence/near_present_test.go).

Local mutations evict their target entries before dispatch and again when
the call completes, including errors and failed conditions. This applies to
refresh fronts as well as invalidating fronts, and to both map and cache
handles sharing the name in the session. An acknowledgement does not admit
the request payload: a later peer write, a trigger or an expiry may already
have changed the mapping. The next read fetches the current value. Peer
events continue to refresh resident entries outside those local write
fences. A filtered mutation has unknown key scope and clears the front.

### Logical invalidation

The [C++](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/net/cache/CachingMap.cpp#L1633-L1650)
and [.NET](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Cache/CompositeCache.cs#L2379-L2397)
logical registrations filter out **synthetic deletes**. Dropping all
synthetic events would also discard inserts and updates. Retaining an
evicted resident may be appropriate when the backing store can reload
the identical value and the application accepts the risk of stale reads.
Retaining an expired authorization or price can violate the application's
contract.

The event-based strategies evict on every observed delete. On both protocols synthetic and priming
are independent metadata. V1 also carries an expiry flag. On v0
`IsExpired` returns `ErrNotSupported`. An omitted payload cannot decide
why the entry disappeared. Even on v1 a synthetic delete with no expiry
flag does not prove that a reload would return the same data.
[Deletion tests](../coherence/event_metadata_test.go) check refresh and
invalidation with both formats and both flag states.

Go retains eviction on all observed deletes. Ignoring synthetic deletes
would require independent proof that the entry can be reloaded unchanged
and a policy for unknown causes and remaining server lifetime. Neither
protocol supplies those guarantees. There is no logical mode.

### Listener-free caching

[Extend's no-listener strategy](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Cache/CompositeCache.cs#L36-L72)
can suit immutable, versioned keys. Use this mode only when the application
accepts stale reads, including after a peer removes an entry or the
service expires it.

```go
reader, err := coherence.NewNearReader(ctx, versions, coherence.NearCacheOptions{
    InvalidationStrategy: coherence.ListenNone,
    TTL: 30 * time.Second,
    HighUnits: 200,
})
if err != nil {
    return err
}
defer reader.Close()
```

`NewEncodedNearReader` accepts the same options for POF. Choose a TTL of
at least 256 ms and exactly one positive entry or serialized-byte limit.
The mode is only available on independent readers. It adds no key or
all-entry subscription. The source keeps its normal lifecycle stream.

Local age starts when the reader reserves a fill, including bulk misses.
Hits never extend it. A late reply can satisfy its original caller but
cannot warm an expired entry or accept another waiter past the deadline.
This bounds local reuse. It cannot establish the age of data at the server
or guarantee freshness by the time a call returns.

Writes through the same session still fence fills. An observed truncate
or connection gap clears the reader, which bypasses its front during
recovery. Release, destroy and close retire it. Acquire a new reader for
a recreated cache. Use a direct read for a freshness-sensitive decision.

## Trigger ownership

A trigger can change another client's write. [Extend registration and
removal](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L755-L806)
send the trigger itself. A client listener ID is insufficient to recover
rule ownership.

A retained two-session Go probe used an isolated CE 27.01 cluster with
v0 and v1, JSON and POF, and both storage formats. In every combination
a peer initialized the key to 10. A FilterTrigger with the ignore action
left the value at 10 after the peer put −10. The put still succeeded.
The same behavior held immediately after installer close and again 300 ms
later. After the peer explicitly removed the same trigger the put stored
−10 in all eight cases. The probe established survival across close for
that interval. It did not measure permanent persistence, deduplication or
reference counting.

### Requirements for a managed API

1. Assign one administrative owner per cluster, service, scope, cache,
   target and rule. Retain the serializer, matching configuration and
   exact serialized registration outside the installing session.
2. Coordinate concurrent installers. An equal rule may be shared.
   Removing it without ownership checks can affect other applications.
   Define conflict detection or require a server-owned lease and identity.
3. After an interrupted acknowledgement, record an unknown outcome.
   Reconcile with an authoritative service inventory or an authorized
   isolated behavioral probe before any further mutation. Never replay
   an install or removal simply because a connection reopened.
4. On release or shutdown, explicitly remove only owned rules and verify
   their absence from a peer. Preserve unresolved cleanup work across
   shutdown. On reconnect verify cache identity before targeting a newly
   created cache of the same name.

These requirements go beyond ordinary listener recovery. Go does not
expose managed trigger installation. A durable server registration ID,
owner checks, status lookup and conditional removal would enable recovery
without guessing which rule is active.

## Map listener identities

Keep the listener and selector used for registration so the same objects
can be used for removal. Each must be a comparable, non-nil Go value that
equals itself. For a custom filter containing slices, pass a stable pointer.
A plain nil filter still selects all entries. A typed nil filter is invalid.
Event masks must specify at least one of the six supported event bits and
no unknown bits.
