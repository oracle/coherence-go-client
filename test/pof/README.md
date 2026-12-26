# Go POF conformance checks

The native codec tests use the [shared Java fixture pack](https://github.com/oracle/coherence/issues/216).
The pinned S1 revision is 1.0.0 from
[the Java source revision](https://github.com/oracle/coherence/commit/89656f317bf7121324f815edb1d4494afb2fc365).
Sessions default to JSON. Select native POF with `coherence.WithFormat("pof")`.
Pass `coherence.WithPOFRegistry(&registry)` to snapshot the application types
registered with `pof.Register`. See the [Account mapping](driver/main.go).

## Supported subset

The first live path covers map and cache data with `Put` (including the
previous value), `Get`, `PutAll` and `GetAll`. Keys must be comparable in Go.
For interoperability, use identical key types and schemas across clients.

* Built-in values include `bool`, `int16`, `int32`, `int64`, `float32`,
  `float64`, UTF-8 strings, `[]byte`, `[]int32` and `[]any` collections of
  supported built-ins. Go `int` maps to Java Integer and fails outside the
  signed 32-bit range. Use `int64` for Java Long.
* Register top-level structs using application type IDs of at least 1000,
  nonnegative versions and increasing property indexes. Missing properties
  read as their zero value. A newer data version is rejected. Applications
  must agree on property meanings even if the types and versions match.
* A raw root is limited to 16 MiB, 65,536 items and 64 levels. The transport
  may impose lower limits. Missing response bytes and POF null both yield
  a nil result. No general opaque byte forwarding API is exposed.
* Nested portable registrations, reference graphs, preservation of unknown
  future fields and general Go map encodings are outside this subset. The
  wire fixtures include examples such as MapEventFilter that exercise the
  codec only. Built-in query controls, near caches, queues, deques and topics
  are unsupported for POF sessions. Use a JSON session for these features.

The [live Java conversion checks](https://github.com/oracle/coherence/issues/217#issuecomment-8088339056)
exercised Go gRPC v1 on CE 26.10 and 27.01-20261224.140646-50 (proxy and JSON
27.01-20261224.140933-50). The Account sequence below preserved the application
bytes with zero application codec calls on matching POF storage. Java storage
required proxy conversion. Those measurements exclude keys, control objects
and protocol envelopes. Go v0 fallback has scripted coverage only.

## Offline and scripted tests

The tests use the pinned data and a loopback gRPC server for v1 negotiation,
serializer rejection and v0 fallback. No external server or JVM is required.

Run both suites from the repository root.

```sh
go test -race ./internal/pofvectors ./coherence/pof
go -C test test -race ./pof/...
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

## Live tests

Use an isolated [Java S2 fixture](https://github.com/oracle/coherence/issues/217)
with a plaintext v1 endpoint in the default scope. The fixture must map
`pof-*` to ConfigurablePofContext storage and `java-*` to DefaultSerializer
storage. Type 10002 is the fixture's Account v2. Java storage must allow that
specific class in the test JVM. Keep production policy unchanged.

Set `HOST` and `PORT` to the fixture endpoint. The live test creates unique
cache names for primitive round trips, bulk requests, invalid keys and an
intentionally mismatched Account reader.

```sh
GO_POF_TEST_ADDRESS="$HOST:$PORT" go -C test test -race -count=1 -v ./pof -run '^TestLivePOF$'
```

The separate driver takes `HOST PORT CACHE OP`. Build it once from the
repository root. Each invocation uses a fresh client session, performs one
operation and checks the result. It prints the actual gRPC message payloads
in hex and exits unsuccessfully on a mismatch. Use only test data.

```sh
driver="$(mktemp -d)/go-pof-driver"
go -C test build -o "$driver" ./pof/driver
for storage in pof java; do
  cache="$storage-go-$(uuidgen)"
  for op in put overwrite get putall getall; do
    "$driver" "$HOST" "$PORT" "$cache" "$op" || exit 1
  done
done
```

The first put writes Ada's EUR account at key `a` with balance 42 and expects
no previous value. Overwrite expects 42 and sets 43. Get expects 43. PutAll
sets `a` to 42 and `b` to 43. GetAll verifies both keys in any order. The
driver leaves the entries available to a Java reader. Record the CE core
and proxy build IDs with the traces. Use the Java storage and proxy counters
to distinguish binary pass-through from a conversion that returns identical
bytes.

## Updating the fixture

Copy `prj/test/functional/grpc-client-tck/fixtures/pof/manifest.json` from the
approved Coherence CE revision unchanged into
[the test data directory](../../internal/pofvectors/testdata/manifest.json).
Update the revision and SHA-256 in [the loader](../../internal/pofvectors/manifest.go)
together and review the example counts, type IDs, versions and property layouts.
Keep the generator in the shared Java project.
