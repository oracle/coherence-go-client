# Empty reducer qualification

Affected proxies can return a JSON serialization error when Reduce or
Reducer finishes with no matching entries. This includes an empty cache,
a filter that matches nothing and an explicit empty key selection. See
[Coherence #259](https://github.com/oracle/coherence/issues/259). An error
does not establish that the result was empty. Go propagates it to the caller.

For a release qualification, point `GO_POF_TEST_ADDRESS` at the split
test fixture and set `GO_POF_TEST_PROTOCOL` to the expected protocol.
Run this strict test from the test module once per protocol with the same
protocol selection as the conformance runner.

```sh
GO_POF_VERIFY_EMPTY_REDUCERS=1 go test -race -count=1 -v ./pof -run '^TestPublishedEmptyReducers$'
```

The test uses disposable caches with JSON and POF sessions on both stores.
It checks the empty maps, nested results, exact nonempty keys and values
and a subsequent read. It requires a server with the correction and does
not relax the assertions on historical releases.
