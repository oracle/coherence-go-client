# Query recorder validation

Use `aggregators.Record()` for EXPLAIN or `aggregators.Record(aggregators.Trace)`
for TRACE. Pass one recorder directly to Aggregate or AggregateFilter.
Explicit key selections, including empty and view key selections, and
placement inside Priority, Composite or a group are rejected before dispatch.

The reply must match the requested mode. An empty results array is valid.
Each partial must describe the same positive partition count. An empty mask
selects no partitions. Populated masks cover the required number of 64-bit
words with no bits beyond the service partition count and no overlap between
partials. Both protocols use the same checks. The JSON form of the legacy
QueryRecorder map now returns signed int64 mask words, matching POF.
Use PartitionSet.Partitions on the typed result to inspect partition IDs.
