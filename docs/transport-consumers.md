# Using gRPC and native Extend in one Go application

The [native Extend epic](https://github.com/oracle/coherence-go-client/issues/454)
covers an experimental source feature. It is outside the prepared v2.4.0
scope. All client releases remain [on hold](releasing.md#current-publication-hold).

## Choosing a transport

Existing applications keep gRPC and JSON by default. Keep the default
session for JSON workloads and services that require gRPC. For a shared
POF cache, use one session per endpoint. For example, with local plaintext
proxies and a caller-provided context, open the two clients as follows.

```go
grpcSession, err := coherence.NewSession(ctx,
    coherence.WithAddress(grpcAddress), coherence.WithPlainText(),
    coherence.WithSharedCacheHandles(),
    coherence.WithTransport(coherence.TransportGRPC), coherence.WithFormat("pof"))
if err != nil {
    return err
}
defer grpcSession.Close()

extendSession, err := coherence.NewSession(ctx,
    coherence.WithAddress(extendAddress), coherence.WithPlainText(),
    coherence.WithTransport(coherence.TransportExtend), coherence.WithFormat("pof"))
if err != nil {
    return err
}
defer extendSession.Close()
```

The example opts into [shared map and cache handles](session-transport.md#sharing-map-and-cache-handles)
on gRPC to match Extend. Omit `WithSharedCacheHandles` if your gRPC
application needs separately configured map and cache handles.

Both use the existing Go module and exported cache API. The installed
binaries still include Go gRPC dependencies even when an application opens
only Extend. The native client needs no Java process, C binding or local
translation service. Java below is the test server and independent reader.
See [session transport](session-transport.md) for TLS, direct addresses,
NameService, recovery and the operation matrix.

### Migration checks

1. Verify that both addresses serve the intended cluster, cache name,
   scope and storage. Use the same POF type IDs, field indexes, value
   types and key association rules. Register application types on each
   session before use. Selecting POF does not migrate stored JSON data.
2. Prove identity with representative keys. The test uses a composite
   key and two distinct keys associated with the same tenant. It also
   distinguishes Java Integer 42 from Long 42 outside POF's compact
   integer range. For JSON exchange the test uses strings. Do not assume
   numeric key widths or serialized bytes survive a format conversion.
3. Use `Lookup` to distinguish missing, mapped null and zero. Compare
   storage readback before relying on the new writer. Each session owns
   its handles, subscriptions and local state. Release preserves stored
   data. Destroy affects other clients using the same cache.
4. Check `Session.Capabilities()` on the selected connection. Unsupported
   operations return errors. On Extend, cache `IsReady` requires NamedCache 11 or later
   and can return false when the service lacks storage. NamedCache 10 still
   supports ordinary cache operations. Extend has no JSON session, gRPC
   diagnostics,
   paged queue, remote lock or invocation API. Neither provider automatically
   retries an uncertain mutation on the other. Reconcile before retrying.
   A reconnect does not imply durable event replay or a query snapshot.

## Qualification matrix

Each run starts a private, single-member stock **Coherence CE 26.10 build
123790** deployment with POF storage, a gRPC proxy and a POF Extend proxy
on separate IPv4 loopback ports. The second run disables the v1 service
on a fresh member. Both use the same committed configuration and the
[45 pinned JARs](../tools/releasecheck/testdata/transport/ce26.10.sha256).
The tests check the class origins of storage, both proxy paths, serializers
and the generated model.

| Application | v1 service enabled | v1 service disabled |
| --- | --- | --- |
| [Existing defaults](../tools/releasecheck/testdata/transport/default/main.go) | gRPC JSON, CacheService 1 | gRPC JSON, v0 |
| [Extend only](../tools/releasecheck/testdata/transport/native/main.go) | POF, Messaging 3 / CacheService 2 / NamedCache 13 | Same Extend profile |
| [Both in one process](../tools/releasecheck/testdata/transport/mixed/main.go) | Default gRPC JSON, explicit gRPC POF (CacheService 1), Extend POF | Default gRPC JSON, explicit gRPC POF (v0), Extend POF |

The v0 path uses the client's ordinary missing-service negotiation. The
ordinary gRPC cache session requests version 1. With the v1 service enabled,
the mixed consumer registers filtered count over Extend and long sum over
a separate gRPC CacheService 2 subchannel. It reads and removes each through
the other provider, checks an unrelated definition, and verifies that local
release preserves a shared registration. With v1 disabled, gRPC v0 refuses
the operation and the native registration stays usable.

Each run passes a shared string from Java through the three installed
binaries. The mixed application edits a Java parcel via Extend and gRPC
while retaining unread POF hierarchy levels and nested fields. Both POF
providers take turns as writer and observer. The observer adds ordinary and
priming listeners to the same key. Only the priming owner receives the
initial value. Both must see the full old and new values on the next
update. The observer also checks a filtered query and an exact 64-bit sum. The default gRPC application keeps its map usable after cache
release. With shared ownership the mixed application uses both acquisition
orders, checks raw POF after typed release, rejects incompatible expiry,
and exercises a stale alias after reacquisition. It destroys disposable
caches in both directions, checks all aliases and closes sessions independently.
[Java](../tools/releasecheck/testdata/ConsumerPeer.java) checks final storage.

The matrix qualifies this cache deployment only. Separate
[native interoperability tests](../coherence/internal/extend/README.md)
cover changed endpoints, TLS, listener restoration, near caches, views and
lost confirmations. Older deployments, Java-serialized storage and mixed
server versions need their own evidence. The gRPC
[server compatibility requirements](releases/v2.4.0.md#operation-compatibility-matrix)
still apply.

### Optional messaging

The consumer verifies that opening a POF cache session alone leaves
messaging disabled. Messaging has independent qualification and opt-ins.

| Service | Separate requirements and evidence |
| --- | --- |
| [Extend Topics](session-transport.md#native-extend-topics) | `WithPOFMessaging()`, TopicService 1 and NamedTopic 1. `TestJavaTopics` checks the simple subscriber, ownership, commit and redelivery. |
| [Extend FIFO and deque](session-transport.md#native-extend-queues) | POF messaging plus verified, explicitly named Java simple queue caches. `TestJavaQueues` checks index, expiry, ownership and uncertain outcomes. |
| [gRPC messaging](../README.md#grpc-queues-and-topics) | Separate v1 services and deployment-specific operation support. A cache handshake establishes neither service. |

## Reproduce from a committed checkout

Use Go 1.26 or 1.27 with race support, JDK 21, Maven, Git and Python 3.9+
on a Unix host. Run from the repository root with a new output directory.

```sh
out=$(mktemp -d)
python3 -u tools/releasecheck/transport.py "$out/check"
```

The [runner](../tools/releasecheck/transport.py) uses the existing module
packager with a private `v2.0.0-transportcheck.g<commit>` label, a fresh
module cache, `GOWORK=off` and no replacements. It verifies the archive
downloaded from the local file proxy. It then disables further dependency
downloads and builds all three consumers under the race detector. Each
binary must embed the selected module version and checksum. The runner
does not publish a module, tag or release.

Inspect `receipt.json`, `module.json`, the server and class-load logs, and
`transport.json` in the output. The last file records both deployments,
JVM exits, binary dependencies and the exact source and archive identities.
CI runs this on Linux on both Go versions. For a supplemental local check,
set `EXTEND_DOTNET_PEER` to the absolute path of the
[classic .NET peer](../coherence/internal/extend/README.md) and put
`dotnet` on PATH. It reads the Go bulk write, edits and reacquires the
same parcel, then Java verifies the result.
