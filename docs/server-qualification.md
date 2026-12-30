# Checking a Go client upgrade

## Consumer version

The latest published Go client tested for this comparison was v2.3.1.
Its module declares Go 1.23.0. The current branch declares Go 1.26.0.
Check the consumer's toolchain, module selection and any vendored copies
before deploying a candidate. A branch change does not update existing
consumers.

* On v2.3.1 an empty or nil key slice can select the whole cache in
  `InvokeAllKeys`, `InvokeAllKeysBlind` and `AggregateKeys`. In particular,
  skip an empty mutation before calling that version. Require the fix
  for [#284](https://github.com/oracle/coherence-go-client/issues/284)
  when relying on empty-input aggregates.
* Race-enabled testing of v2.3.1 also found a read of the shared log level
  during session turnover concurrent with configuration of the next
  session. The current implementation synchronizes access. Exercise session
  setup, shutdown and logging together under the race detector.
* For a local checkout, use the following commands in a disposable copy
  of the consuming module. To check a release, remove the replacement
  and require the exact published version instead.

```sh
go version
go mod edit -replace github.com/oracle/coherence-go-client/v2=/absolute/path/to/coherence-go-client
go list -m -json github.com/oracle/coherence-go-client/v2
go test -race ./...
```

Use an isolated two-row cache on each enabled transport. Confirm that
empty keyed mutations leave both values intact, empty Count returns zero,
and a singleton changes only the selected key. Check whole-cache Count
and a subsequent read on the same session. Test the corresponding
application key mappings, serializers and storage configurations.

## DoubleMax on the storage members

The POF `DoubleMax` aggregator executes Java code. The historical
`com/tangosol/util/aggregator/DoubleMax.class` observed on CE 14.1.2-0-10
and 15.1.1-0-6 has SHA-256
`9f661802f44e00a690eeca49901399f2244e3ee7e21a38834408d423935a1d50`.
It initializes the maximum with the smallest positive double. Even
the maximum of two negative numbers or two zeros can therefore be
positive. This also affects groups and partial results.
See [Coherence #256](https://github.com/oracle/coherence/issues/256).

Check the actual loaded classes across the storage service, including
during a rolling upgrade. On a disposable cache verify an all-negative
maximum, signed zero, negative infinity, NaN and grouped results before
relying on these operations. The split-member harness records the exact
historical behavior only for the fingerprint above. All other builds
must return the correct result. Go returns what the server calculated.
Changing small positive answers in the client would also change legitimate
data. Use a qualified server build.
