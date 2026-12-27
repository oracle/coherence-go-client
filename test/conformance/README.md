# Go S4 peer

[The v1 contract](https://github.com/oracle/coherence/issues/219#issuecomment-8110922453)
defines the JSON Lines boundary. Its SHA-256 is
`f893d54696944c7536bb0e99b48b4847b1804cf7ddf047d3a747e9a7666b2176`.
Go reads the same [S1/S2/S3 pin](../../java/coherence-go-test/conformance/fixture.json)
as the [POF tests](../pof/README.md). This directory contains test tooling.
The [joint rotation](https://github.com/oracle/coherence/issues/219) consumes
a reviewed Go revision separately.

## Run one role

Use a dedicated plaintext test endpoint with the pinned Java types. Build
from the Go repository root. The runner starts a separate process for each
role, shares one fresh cache name among them and owns that cache's cleanup.

```sh
work=$(mktemp -d)
go -C test build -buildvcs=true -o "$work/peer" ./conformance
name="pof-s4-$(uuidgen | tr -d '-' | tr '[:upper:]' '[:lower:]')-scores"
"$work/peer" 127.0.0.1 1408 "$name" pof reader <<'EOF'
{"id":"h","op":"hello","args":{"protocol":"v1","contractVersion":1}}
{"id":"g","op":"get","args":{"key":"k"}}
{"id":"q","op":"query","args":{"predicate":{"kind":"greaterThan","threshold":{"root":"Integer","value":10}}}}
{"id":"c","op":"close","args":{}}
EOF
```

Arguments are `HOST PORT CACHE FORMAT ROLE`. Choose `json` or `pof` and
`writer`, `reader` or `subscriber`. Use `GO_S4_SCOPE` for a nondefault scope.
The cache prefix selects the fixture's storage service. Each process checks
its negotiated protocol and the embedded Java fixture. Check the revision
in `hello` against the commit selected by the runner. The locally built
binary includes the VCS revision when built in a Git checkout. The build
reports the peer module version and Go runtime separately. The test module
uses the client source at that same revision through its local replacement.

Send one command at a time with a distinct string ID and object arguments.
Only replies go to stdout. Invalid operations and arguments return correlated
errors. Invalid framing, invalid IDs and deadlines that expire during an
operation terminate the process with a failure status. For example, this
must exit nonzero without opening a connection.

```sh
printf '%s\n' '{bad json' | "$work/peer" 127.0.0.1 1 "$name" json reader
```

Each line is limited to 1 MiB. The default operation timeout is 15 seconds,
with accepted deadlines of 1–120,000 ms. Startup, close and cleanup each
have a 15-second ceiling. Do not replay a timed-out mutation.

## Capabilities

| Path | Contract behavior |
| --- | --- |
| v0 and v1 | Each session uses a loopback test relay. For v0 the relay refuses v1 with Unimplemented. The client checks the selected protocol. |
| CRUD and query | String keys. Use native JSON scores, booleans, strings and null. POF tags preserve Integer, Long, Boolean and String. Supply Long and Account balance as signed decimal strings. Use greaterThan on integer scores. |
| Presence | A nil Get uses a quiescent existence check. An ambiguous previous value has unknown presence by default. Only request `preflightPresence:true` during single-writer phases without competing expiry or mutations. It uses a separate existence check. |
| Account 10002 | A separate v1 schema session edits the retained Go object and preserves its unknown currency and data version. The independent storage member verifies the v2 result. |
| Subscription | One subscription per process. Register lite 20 before full 41. Both use scores above ten. Request `view:true` for a maintained view. The snapshot reads only its committed image. |
| Near reads | `nearGet` requires a subscription. Set `GO_S4_NEAR` to `invalidate` or `off` for either format. Only JSON accepts `update`. The adapter defaults to invalidation for JSON and off for POF. Ordinary reads use a separate uncached session. |
| Evidence | `events` retains up to 1,024 rows per generation and eight generations. Older cursors return `CURSOR_EXPIRED`. Generations and filter IDs are logical. Raw wire bytes, ACK UIDs and optional external barriers are unavailable. |

`interrupt` retires the subscription's active streams, including the private
view stream, and waits until their replacements are held at the relay. Keep
the interruption within the client's recovery budget. Use a separate writer
for outage mutations. `resume` releases the gate, waits for the listener
restore through an acknowledged temporary key subscription and verifies a
new ready view generation where requested. Actual event receipt and the
Java query comparison are independent assertions. No event replay is assumed.

## Reproduce the matrix

Set `TCK` and `work/cp` as in the [split-member instructions](../pof/README.md#reproducing-the-split-member-checks).
The example uses CE 26.10, JDK 21 and the default scope. Use the JDK
selected by the release resolver for each other build.

```sh
export GO_TCK_COMMIT="$(git -C "$TCK" rev-parse HEAD)"
export GO_S4_REVISION="$(git rev-parse HEAD)"
go -C test build -race -buildvcs=true -o "$work/peer" ./conformance
GORACE=atexit_sleep_ms=0 python3 -B test/conformance/matrix.py \
    "$TCK/fixtures/live" "$work/cp" "$work/peer" --ce 26.10 > "$work/peer.jsonl"
go -C test test -race ./conformance/... ./pof/...
go test -race ./internal/pofvectors ./coherence/...
go test -run '^$' -bench '^BenchmarkNearReads$' -benchtime=1000x -benchmem -count=3 ./coherence
```

The scenarios follow the [JavaScript peer's shared
cases](https://github.com/oracle/coherence-js-client/tree/dfd0a942f39df0a49fe1c1c7539626c7301d5336/test/conformance).
The [CI workflow](../../.github/workflows/build.yaml) resolves each stable
line's latest patch and tests Go 1.26.x and 1.27.x. The image digest, JAR
hash and exact version in the artifact identify each run.

| CE line | Peer qualification |
| --- | --- |
| 14.1.1.0.x | Startup only. Stock image lacks a gRPC proxy. |
| 14.1.2.0.x, 15.1.1.0.x | Both protocols, JDK 17. |
| 26.1.0.0.x, 26.10.x including 26.10, 27.01-SNAPSHOT | Both protocols, JDK 21. |

[The matrix](matrix.py) starts isolated JVMs and destroys their test
environment on exit. It checks malformed input, two proxy JVM restarts
with storage retained, 20 score cases and four Account cases per release.
Each score case exercises all eight shared transitions, same-key markers,
three stream interruptions with a view and a fourth without a view. The
[storage-side Java peer](S4Member.java) and independent Go processes alternate
writes and check each other's data. The configured scope and TLS jobs use
[the public Go client directly](../e2e/scope/named_map_test.go).
Scripted tests cover truncation during bootstrap and repeated proxy restarts.

The benchmark compares uncached, refresh and invalidate reads for strings
and nested values with one key per ten reads. It records elapsed time,
allocations and RPC count at a stubbed transport boundary, excluding network
latency. Live reports count observed events and operations separately.
Use the S2 reports for measured binary pass-through versus conversion.
Neither a successful read nor an event acknowledgement establishes zero
application codec activity.
