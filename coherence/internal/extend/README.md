# Native Extend cache proof

[Go #455](https://github.com/oracle/coherence-go-client/issues/455) checks
whether an older Go POF model can safely edit a newer Java object through a
real Extend proxy. [Go #456](https://github.com/oracle/coherence-go-client/issues/456)
exercises this internal adapter through the [public session API](../../../docs/session-transport.md).
The Go client's gRPC defaults are unchanged.

## Scope

* Connect by direct TCP or scoped NameService v1. Offer only Messaging 3,
  CacheService 1 and NamedCache 10. Channel zero can reply with the Java
  pre-negotiation factory version 4. Open CacheService on channel zero,
  ensure the cache on the service channel, and confirm the returned
  NamedCache channel ID before using it.
* Frame Extend messages with packed lengths and channel IDs. Control
  properties use protocol POF. Each application key or value travels as
  Binary containing its own external POF marker. Use ordinary, lossless
  keys with the existing Go key serializer. Verify the exact returned key.
* Like the [.NET Extend adapter](https://github.com/oracle/coherence-dotnet-extend-client/blob/c26d251af977c5bc71bc7097e4c0132e094ff12c/src/Coherence.Client.Extend/ExtendCache.cs),
  read one key with a single GetAll (21). No row means absent. A row can
  contain a POF null or integer zero. Put (5) and Remove (6) use default
  expiry. Go requests the previous value in the same operation using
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

[The epic](https://github.com/oracle/coherence-go-client/issues/454) tracks
decorated and associated keys, events and other services separately. This
proof assumes a dedicated test cache with no unsolicited events. It makes
no claim about remote destruction or release readiness.

## Run from the repository root

The Go tests use recorded CE 26.10 replies and in-memory pipes. The live
test requires JDK 21 on PATH and the stock Maven Central
`com.oracle.coherence.ce:coherence:26.10` core JAR. The Native POF CI job
checks its SHA-256 and runs both tests on both supported Go versions.

```sh
go test -race ./coherence/internal/extend
export EXTEND_COHERENCE_JAR="$HOME/.m2/repository/com/oracle/coherence/ce/coherence/26.10/coherence-26.10.jar"
go test -race -v -count=1 -timeout=4m -run '^TestJava(Cache|Connectivity)$' ./coherence/internal/extend
```

[Go #457](https://github.com/oracle/coherence-go-client/issues/457) adds
`TestJavaConnectivity`. It uses JDK keytool and temporary certificates, two
stock Java proxies on private ports, and a fixture load balancer which
prefers the newest member. It checks direct and scoped discovery, mutual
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

Classic .NET reads the Go edit, changes the name, releases and reacquires
the cache, then checks the edit. The second Go session sees that name
before Java verifies the final parcel directly in storage. This optional
step runs locally and keeps the regular Java and Go test independent of
the .NET SDK.
