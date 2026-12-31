# Preparing an aggregate request

Use an explicit identity extractor to aggregate whole values. Composite
requires one or more aggregators. GroupBy and Priority require a child
aggregator. Supply nonempty path segments to named extractors. Missing
extractors and nil delegates, including typed nil pointers, are invalid.

Priority uses scheduling levels 0, 1 and 2. Both timeouts are milliseconds,
with 0 for the service default and -1 for no server timeout. A context may
still expire. An empty key selection is valid and keeps the aggregator's
own empty result.
