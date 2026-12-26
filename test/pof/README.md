# Offline POF conformance checks

The native codec tests use the [shared Java fixture pack](https://github.com/oracle/coherence/issues/216).
The Go client still uses JSON. These tests exercise the private wire codec directly
and require no running server or JVM.

Run both suites from the repository root.

```sh
go test -race ./internal/pofvectors ./coherence/pof
go -C test test -race ./pof
```

To supply a Java peer with independently generated frames, choose an output file
and disable test caching. The file contains a JSON object mapping each vector ID
to its lowercase hexadecimal gRPC value.

```sh
COHERENCE_POF_VECTOR_OUTPUT="$PWD/go-pof-frames.json" \
  go test -count=1 -run '^TestJavaVectors$' ./coherence/pof
```

The writer takes logical inputs from the manifest. The tests compare the result
with the Java bytes for canonical examples and check decoded values for every
example. A frame adds one external marker to the entire raw root. A valid root
can itself start with `0x15`, as in the BigDecimalMax example.

## Updating the fixture

Copy `prj/test/functional/grpc-client-tck/fixtures/pof/manifest.json` from the
approved Coherence CE revision unchanged into
[the test data directory](../../internal/pofvectors/testdata/manifest.json).
Update the revision and SHA-256 in [the loader](../../internal/pofvectors/manifest.go)
together and review the example counts, type IDs, versions and property layouts.
Keep the generator in the shared Java project.
