# Reconcile selected keys with the server

Use `coherence.ReconcileRows(ctx, source, predicate, keys)` to get matching
entries in first-request order. A row with a nil `Value` represents a mapped
null. A pointer to zero remains distinct. Absent, expired or excluded keys
produce no row. A nil predicate matches every requested mapping.

The client coalesces duplicate serialized keys, validates returned identities
and bypasses the near cache. It requests up to 256 distinct keys at a time.
If a requested key cannot be represented inside a restriction, the client
scans the predicate once and retains only requested matches. All operations
share one deadline. An error discards all staged rows. Concurrent changes can
be visible between batches.

`ReconcileEntries` keeps the original map API. Check map membership to
distinguish a miss from a match. It maps a matched null to the zero value of
the Go value type.
