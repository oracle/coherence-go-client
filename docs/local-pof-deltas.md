# Editing POF maps and exchanging binary changes

Use a complete `pof.RawValue` as the base. Obtain an embedded map by
calling `Property` on its parent, edit the map, then put the returned
frame back with `WithProperty`. All edits return new frames. The original
remains usable.

```go
key, err := pof.Encode("extra")
if err != nil {
    return err
}
nullValue, err := pof.Encode(nil)
if err != nil {
    return err
}
added, err := base.InsertMapValue(key, nullValue)
if err != nil {
    return err
}
patch, err := base.ExtractDelta(added)
if err != nil {
    return err
}
copyOfAdded, err := base.ApplyDelta(patch)
```

* `InsertMapValue` appends in wire order and rejects existing keys.
  `WithMapValue` replaces an existing value. `WithoutMapKey` removes the
  pair and leaves a missing key alone. Insertion and removal reject maps
  containing duplicate key encodings. The count can grow or shrink
  without rewriting siblings.
* Match keys by their exact standalone POF bytes. Use the declared type in
  uniform slots. Integer and Long can carry the same number with different
  identities. Only tagged slots support an explicit null. The editor has
  no access to application-specific Java equality or serializer logic.
  Use a consistent key schema and writer across participants.
* `ExtractDelta` and `ApplyDelta` use Coherence's `BinaryDeltaCompressor`
  format on the **complete external frame**. A nil delta means unchanged.
  A full replacement is often smaller for short values. Encoders can
  choose different extract and append blocks that yield identical bytes.
  Pair each patch with the exact base. The format carries no base identity.
* The supported subset includes nonempty framed replacements and bounded
  extract and append streams with a final terminator. The editor rejects
  empty binary results, identity graphs, noncanonical lengths, invalid
  ranges, trailing operations and invalid reconstructed frames. The
  existing depth, byte and item limits apply to the result. Changes are
  also limited to 65,536 operations.
* All of this runs locally. The gRPC cache API still sends complete
  values. A delta implies no locking or concurrency guarantee. The Java
  checks regenerate source and target maps, exchange changes in both
  directions and verify the final bytes and the presence of a mapped null.
