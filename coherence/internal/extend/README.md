# Native Extend interoperability tests

[Go #455](https://github.com/oracle/coherence-go-client/issues/455) checks
whether an older Go POF model can safely edit a newer Java object through a
real Extend proxy. [Go #456](https://github.com/oracle/coherence-go-client/issues/456)
exercises this internal adapter through the [public session API](../../../docs/session-transport.md).
The Go client's gRPC defaults are unchanged.

## Scope

* Connect by direct TCP or scoped NameService v1. For caches offer only Messaging 3,
  CacheService 1–2 and NamedCache 10–13. Channel zero can reply with the Java
  pre-negotiation factory version 4. Open CacheService on channel zero,
  ensure the cache on the service channel, and confirm the returned
  NamedCache channel ID before using it.
* Frame Extend messages with packed lengths and channel IDs. Control
  properties use protocol POF. Each application key or value travels as
  Binary containing its own external POF marker. Use the Go key serializer and
  decorate each routing key without replacing its application identity.
* Like the [.NET Extend adapter](https://github.com/oracle/coherence-dotnet-extend-client/blob/c26d251af977c5bc71bc7097e4c0132e094ff12c/src/Coherence.Client.Extend/ExtendCache.cs),
  read one key with a single GetAll (21). No row means absent. A row can
  contain a POF null or integer zero. Put (5) accepts expiry in milliseconds.
  For Put and Remove (6), Go requests the previous value in the same operation using
  ReturnRequired at property 4 for Put and property 2 for Remove.
* A session shares one handle per cache name. Release sends a one-way
  channel close, invalidates every alias and leaves stored data intact.
  Reacquisition creates a fresh handle. Closing one session leaves other
  sessions independent.
* Serialize requests per connection. Check response channel, message type,
  protocol version, request ID and result shape. Bound frames to 16 MiB and
  each exchange to 10 seconds or the earlier caller deadline. A canceled
  waiter never dispatches. Failed I/O or an unexpected reply retires the
  connection. Once any write bytes leave the client, failure to confirm
  success returns `ErrUncertain`. No mutation is replayed. A peer failure
  is reported without deserializing the remote exception.

[Go #459](https://github.com/oracle/coherence-go-client/issues/459) exercises
key and filter changes (11/12), unsolicited events (13), truncate (8) and
CacheService destroy (2). A dedicated event connection processes changes
before, between and after ACKs. Java can include zero slots in the filter
ID array for filters owned by other proxy listeners. Ignore those slots.
Truncate is a lifecycle flag, distinct from an entry update. A cache-channel
close (20) is distinct from loss of the connection.

`TestJavaCache/Events` checks selective priming, retained old values,
transformed filtering, expiry, near readers, continuous views and reuse.
`TestJavaConnectivity` replaces a proxy while the storage member survives
and checks restoration over mTLS. The [epic](https://github.com/oracle/coherence-go-client/issues/454)
tracks additional services. All publication decisions remain separate.

## Topic coverage

[Go #460](https://github.com/oracle/coherence-go-client/issues/460) exercises
[POF Topics](../../../docs/session-transport.md#native-extend-topics) in
`TestJavaTopics`. Each handle negotiates Messaging 3, TopicService 1 and
NamedTopic 1 on a separate connection. The Java peer in
[testdata/TopicPeer.java](testdata/TopicPeer.java) writes a wide integer
and reads an ordered batch published by Go from an independent durable
group. Go checks redelivery before commit, restart after commit, channel
reassignment and loss of ownership even after reacquisition. An opaque
relay holds the publish reply until a separate subscriber observes the
stored value. Canceling the call then leaves the outcome uncertain and
the cache connection usable.

`TestTopicServiceIsolation` exercises both service refusals on loopback.
`TestTopicWire` and `TestTopicCancel` cover response identity, incomplete
and partial results, retired channels and a commit losing confirmation.
These are scripted controls. The CE 26.10 test uses the simple subscriber.

[Go #483](https://github.com/oracle/coherence-go-client/issues/483) also
checks populated, empty, anonymous and reassigned channels on the stock
server. The simple subscriber uses NamedTopic 22 to identify populated
channels, 21 for retained page boundaries and 23 for a single position
seek. A seek returns both a next head and the actual position. The client
checks group progress separately with request 20. The scripted tests
cover malformed and stale replies, cancellation, reassignment on a live
connection and independent outstanding receipts on other channels.

Run the positive seek check on an isolated deployment with a core JAR
for Extend and the matching full gRPC server classpath. Set both variables
to compare the two providers. An unset variable skips that provider.

```sh
EXTEND_SEEK_CLASSPATH=/path/to/coherence.jar \
GRPC_SEEK_CLASSPATH="$(cat /path/to/grpc-classpath.txt)" \
go test -race -count=1 -v -run '^TestJavaSeek$' ./coherence/internal/extend
```

[SeekPeer.java](testdata/SeekPeer.java) publishes five values once. Go
checks the exact next deliveries after partial and drained reads. Java
checks the exact stored commit at each stage and reopens the group to verify
the exact suffix by channel, value and position. The Extend case withholds
a rollback response until Java observes its effect, then cancels the call.
Run this separately from ordinary stock tests. Stock CE 26.10 acknowledged
the partial seek without resuming delivery during the test. Keep seek
disabled on unverified routes, including after server changes.

Keep remaining counts separate from commit verification. In the CE 26.1
development build `26.1.0-0-1-20270102.034757-77`, Java still counted
four pending messages after both transports rewound before the first of
five. Storage reported no commit. The Extend test also observed two
remaining after rolling back from the third message to the second, even
though Java reopened at the third and read all three remaining positions.
The test logs the counts and requires the exact storage positions and
reopened deliveries. It also checks counts after forward commits and
after the final drain.

## Cache-backed queues

[Go #461](https://github.com/oracle/coherence-go-client/issues/461) exercises
[verified FIFO queues and deques](../../../docs/session-transport.md#native-extend-queues)
on NamedCache 10 through 13. [QueuePeer.java](testdata/QueuePeer.java) provisions the
stock simple queue index. It verifies Java reads of Go writes, including
signed IDs, associated partition, a UTF-8 name and integers above 2^53.
Go reads Java writes in both directions. Acquisition requires a false
MaybePagedQueueProcessor (792) result followed by a successful peek.
An ordinary cache and a populated paged queue must remain intact.

The serialized QueueKey (840) contains the queue name hash and a signed
long ID. Its integer decoration uses the natural partition of the boxed
Integer hash. A positive invocation ID offers at the tail and a negative
one at the head. For peek and poll, Long.MAX_VALUE selects the head and
Long.MIN_VALUE the tail. QueueOffer (845) v2 carries a Binary value and
expiry. QueuePeek (846) and QueuePoll (844) return QueuePollResult (842).
QueueOfferResult (841) carries the actual insertion ID and status.

`TestJavaQueues` uses independent backing key checks for default, positive
and never-expire offers. It also checks release, clear, external truncate,
destroy and canceled calls after Java confirms storage changes through
a separate handle. Scripted tests reject malformed results and a channel
close without a matching destroy acknowledgement.

## Numbered query pages

`TestJavaReadiness` runs [Java RemoteNamedCache](testdata/paging/PageClient.java)
and the Go pagers against the same cache on each of the four versions below.
Query 41 sends a LimitFilter (78) at property 1, the keys-only flag at 2
when needed and the filter cookie at 4. PartialResponse 1000 returns the
filter at 7 and its cookie at 8. Ordinary binary transfer cookies (6 to 3)
never enter this exchange. See [paging limits and ordering](../../../docs/query-paging.md#native-extend-pages).
`TestJavaConnectivity` checks loss of the original binding across graceful
and abrupt mTLS proxy replacement.

## Cache readiness

Offer CacheService `[2, 1]` and NamedCache `[13, 10]` (current, minimum) in
OpenConnection property 3.
The Java peer lists only downgrades in property 6 of its response. A
missing entry selects the offered maximum. Each new connection has its own selection,
including a connection to a redirected endpoint. NamedCache 11 or later can send
ReadyRequest (61).

Set these environment variables to stock CE core JAR paths, then run
`go test -race -count=1 -v -run '^TestJavaReadiness$' ./coherence/internal/extend`
from the repository root. Each case skips without its corresponding JAR.

| Variable | CE version | Expected result |
| --- | --- | --- |
| `EXTEND_COHERENCE_V10_JAR` | 14.1.1-0-29 | 10, readiness unsupported, read and write succeed |
| `EXTEND_COHERENCE_V11_JAR` | 14.1.2-0-10 | 11, true with storage and false without storage |
| `EXTEND_COHERENCE_V12_JAR` | 15.1.1-0-6 | 12, true with storage and false without storage |
| `EXTEND_COHERENCE_JAR` | 26.10 | 13, readiness and maintained aggregates |

[ReadyPeer.java](testdata/ReadyPeer.java) checks the storage-disabled
service has no owners and reads back the Go write. The scripted tests
also cover redirects, invalid replies, and a retained handle moving from
11 to 10 and back with reused channel IDs.

## Continuous aggregation

Request 62 extends AggregateFilterRequest. Properties 1 and 2 hold the
filter and aggregator, 3 is the optional W3C trace map and 4 is the Int32
operation (register 1, remove 2, query 3). Register and remove require a
null acknowledgement. Query returns an application Binary, even for a null sum.

Like the [.NET typed adapter](https://github.com/oracle/coherence-dotnet-extend-client/blob/e0f6ed22667acda1f5a7dfd1075abea416813c6a/src/Coherence.Client.Extend/ExtendCache.cs#L138-L171),
Go supports count and long sum. Its [Go API](../../../docs/session-transport.md#maintain-an-aggregate)
also accepts an explicit predicate and extractor. Equivalent definitions
share a registration. Ownership is an application convention.

With the four JARs above, run
`go test -race -v -count=1 -run '^TestJava(Readiness|ContinuousOwners)$' ./coherence/internal/extend`.
The first test checks older channels and filter transitions.
The second runs a storage-disabled 26.10 proxy with one 15.1.1-0-6 or
26.10 storage member. [OwnerPeer](testdata/continuous/OwnerPeer.java)
checks primary ownership and advertised compatibility before and after the
operations. Both caches are ready. Only the current owner accepts registration.
An independent session checks the effect of register and remove before
canceling the caller behind a held reply. The installed consumer checks
cross-provider sharing on one POF service separately.

## Trace propagation

For `TestJavaTracing`, use the 26.10 JAR above. Set `EXTEND_OTEL_DIR`
to a directory containing only the test JARs in
[the checksum list](testdata/tracing/jars.sha256). The
[build workflow](../../../.github/workflows/build.yaml) downloads them
from Maven Central and verifies their digests. Run
`go test -race -count=1 -v -run '^TestJavaTracing$' ./coherence/internal/extend`.

[TracePeer.java](testdata/tracing/TracePeer.java) registers an in-memory
OpenTelemetry exporter for this JVM only. It checks the caller's parent
and state on the service and cache channels and follows the exact event
span returned to Go through storage to the original write. It checks
that the next untraced write starts a new trace. Scripted tests cover
factory combinations, malformed metadata and channel reuse. See the
[public tracing API](../../../docs/session-transport.md#propagate-a-trace-to-java).

## Cache operation coverage

[Go #458](https://github.com/oracle/coherence-go-client/issues/458) exercises
the [public operations](../../../docs/session-transport.md#native-extend-cache-operations)
in `TestJavaCache/NativeOperations`. The Java peer seeds a key associated
with its tenant and independently verifies two Go writes with the same
association. It also puts one 4 KiB value in each of 257 partitions so
Query (41) and InvokeFilter (55) exercise partial responses. Go checks
both results for duplicate, missing and mismatched entries. Additional
tests use in-memory connections to interrupt traversal, reject malformed
or repeated continuations and check ambiguous processor outcomes.

## Membership scans

For key-only Query (41), send true at property 2 on every request before
the optional transfer cookie at 3. PartialResponse (1000) returns format 1
at 2 and a collection of Binary keys at 4. Entry queries use format 2 and
a map at 5. Strip just the integer routing decoration. Check the complete
serialized key identity across fragments, even for keys sharing a partition.
Keep one channel, one deadline and the original row, byte and cookie limits.

For an explicit `InKeySet`, use entry format throughout the traversal.
On stock CE 14.1.1-0-29, 14.1.2-0-10, 15.1.1-0-6 and 26.10 a keys-only
query returned a missing key in the same partition as a stored null.
Reading entries checks the backing mapping and keeps the original
restriction. Go validates and counts the value frames, then discards
them for key results. The same rule applies to restricted repairs of key
views and membership checks for extracted views. `TestJavaReadiness`
deletes a key after subscription and before the initial scan, observes
the deletion on the view channel and checks both repaired images. Java
verifies the partition and the final mappings independently.

`TestJavaCache/Membership` counts complete partial-response bodies on the
loopback proxy, excluding length prefixes and unrelated traffic. On stock
CE 26.10, 257 entries with 4 KiB values took 1,057,175 bytes. The initial
and rebuilt key views each took 1,563 bytes in the same run. The test
allows for different framing lengths and also forces continuation with
257 large keys. It interrupts the listener and view connections while
leaving the foreground connection open, checks the reset and empty front,
then changes data through a peer before allowing the new scan. The new
image reflects that change without assuming replay or snapshot isolation.

## Installed consumer coverage

[Go #462](https://github.com/oracle/coherence-go-client/issues/462)
runs the [installed consumers](../../../docs/transport-consumers.md)
against both proxies on one stock CE 26.10 member. It reuses the
installed module's Java model, POF registrations and server XML.
The checks below cover the native wire, connectivity and optional services
separately.

## Run from the repository root

The Go tests use recorded CE 26.10 replies and in-memory pipes. The live
test requires JDK 21 on PATH and the stock Maven Central
`com.oracle.coherence.ce:coherence:26.10` core JAR. The Native POF CI job
checks its SHA-256 and runs the live tests on both supported Go versions.

```sh
go test -race ./coherence/internal/extend
export EXTEND_COHERENCE_JAR="$HOME/.m2/repository/com/oracle/coherence/ce/coherence/26.10/coherence-26.10.jar"
go test -race -v -count=1 -timeout=4m -run '^TestJava(Cache|Connectivity|Topics|Queues|Tracing)$' ./coherence/internal/extend
```

[Go #457](https://github.com/oracle/coherence-go-client/issues/457) adds
`TestJavaConnectivity`. It uses JDK keytool and temporary certificates, two
stock Java proxies on private ports, a proxy sharing a member port above
32767, and a fixture load balancer which prefers the newest member. Both
NameService and redirect must reach the same multiplexed endpoint and
read the stored value. The test checks direct and scoped discovery, mutual
TLS, refusal of an untrusted application identity, redirect and recovery
after stopping the preferred proxy. The storage member stays up. A TLS
relay also holds a real reply until a separate session observes the write
and the caller cancels. Scripted tests cover partial sends, stale channels,
deadlines, malformed routes and shutdown.

`TestJavaCache` instruments the [newer Java model](https://github.com/oracle/coherence-dotnet-extend-client/tree/c26d251af977c5bc71bc7097e4c0132e094ff12c/tests/PortableTypes/v2)
in a temporary directory. Its four source files under `testdata` use the
Go repository's license header. One Java member owns storage and the
loopback proxy. Java seeds a composite key (type 10001, tenant `shipment`,
int64 ID 9000000001) and a parcel. Go knows Asset 8101 v1 and Parcel 8103
v2. It checks an unchanged round trip byte for byte before changing the
name and weight. Java checks the final data, including the unread
department, intermediate Tracked 8102 and nested Destination 8104.
The fresh Java parcel on this version writes data version 5 at each of
the three hierarchy levels.

## Optional classic .NET exchange

For an independent second Extend client, set `DOTNET_SOURCE` to the
[.NET checkout](https://github.com/oracle/coherence-dotnet-extend-client/tree/c26d251af977c5bc71bc7097e4c0132e094ff12c)
and `CLASSIC_DIR` to the directory containing the classic .NET 10
`Coherence.dll` and its runtime dependencies. With the .NET 10 SDK and
the JAR above, generate the older model and run the same test on Unix.

```sh
out=$(mktemp -d)
mkdir "$out/v1"
javac -proc:none -cp "$EXTEND_COHERENCE_JAR" -d "$out/v1" \
  "$DOTNET_SOURCE"/tests/PortableTypes/v1/*.java
java -cp "$EXTEND_COHERENCE_JAR" \
  com.tangosol.io.pof.generator.PortableTypeGenerator "$out/v1"
java -cp "$EXTEND_COHERENCE_JAR:$out/v1" \
  "$DOTNET_SOURCE/tools/portable-type/GeneratePortableTypes.java" \
  "$out/Models.g.cs" Model sample.Parcel
dotnet build coherence/internal/extend/testdata/classic/ClassicPeer.csproj \
  -c Release --artifacts-path "$out/build" \
  -p:ClassicDir="$CLASSIC_DIR" -p:Models="$out/Models.g.cs"
EXTEND_DOTNET_PEER="$out/build/bin/ClassicPeer/release/ClassicPeer.dll" \
  go test -race -v -count=1 -timeout=2m -run '^TestJavaCache$' ./coherence/internal/extend
```

Classic .NET verifies a Go bulk write containing a wide Long and a mapped
null, then updates the Long for Go to replace conditionally. Java checks
the final Long. Classic .NET also reads the Go parcel edit, changes the name, releases and reacquires
the cache, then checks the edit. The second Go session sees that name
before Java verifies the final parcel directly in storage. This optional
step runs locally and keeps the regular Java and Go test independent of
the .NET SDK.
