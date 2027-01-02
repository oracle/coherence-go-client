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
   diagnostics, paged queue, remote lock or invocation API. Neither provider automatically
   retries an uncertain mutation on the other. Reconcile before retrying.
   A reconnect does not imply durable event replay or a query snapshot.

## Operation support

Choose a session for each workload. Use `Session.Capabilities()` to see
the current negotiated versions. Check cache readiness separately. A ready
cache can still reject a particular processor, lack a required proxy fix
or have an incompatible storage owner. A new connection can select a
different profile, even for a retained handle.

| Operation | gRPC | Native Extend (experimental, POF only) |
| --- | --- | --- |
| Cache access and readiness | JSON by default, POF by choice. The installed stock tests exercise ordinary requests and `IsReady` over v0 and v1. | Messaging 3, CacheService 1–2, NamedCache 10–13. Ordinary operations work on 10. Readiness requires 11 or later. Distinguish an unsupported operation, a service without storage and a transport failure. |
| Ownership and listeners | Separate map and cache handles by default. Opt into shared ownership to match Extend. Check [listener support](extend-migration.md) on each route, including the absent v0 expiry flag. | One live owner per name. Reject conflicting types or options. A temporary priming registration preserves ordinary old values. [Trace propagation](session-transport.md#propagate-a-trace-to-java) uses CacheService 2 and NamedCache 12 or later on the corresponding channels. |
| Expiry and bundling | v0 accepts explicit bulk and conditional expiry. For v1 verify each operation and proxy independently before using [`WithVerifiedV1Expiry`](extend-migration.md#enabling-verified-v1-expiry). | Default-expiry bundles work on 10. Nonzero bundled writes need 11 or later and processor 493 on storage. Check [single, batch and conditional expiry](session-transport.md#conditions-and-expiry) separately. |
| Maintained aggregates | v1 with a separate CacheService 2 or later stream and compatible owners. v0 refuses. | NamedCache 13 and compatible owners. POF count and long sum can share definitions across providers. Explicit removal affects peers. |
| [Filtered queries and numbered pages](query-paging.md) | Check both the sorting and LimitFilter proxy fixes. Forward ordered pages need a separate CacheService 3 or later stream. | Query 41 uses ordinary transfer cookies for scans and separate LimitFilter state for numbered pages. Unrestricted key scans transfer keys. Restricted membership and dirty repairs validate bounded entries and discard values to exclude absent keys. |
| [Effective capabilities](cache-capabilities.md) | CacheService 4 on v1 can probe the actual cache and owners. `WithGuardedCacheOperations` requires fresh evidence on the operation stream. Older profiles report unknown and cannot satisfy a guard. | Reports unknown for effective support, including on a ready NamedCache 13. The gRPC guard option is unavailable. |

A listener gap invalidates local coverage. Wait for fresh subscription
acknowledgments and any required view rebuild before using local state.
A connected session alone cannot establish coverage. Neither provider
promises durable event replay. If a write loses its reply, reconcile
against storage before deciding whether to submit another operation.
A batch may have changed only a subset of its keys.

For numbered Extend pages, storage selects candidates. Go stably sorts the
returned candidates before slicing ordered entry or value pages. Natural
ascending order puts nulls first and inverse order puts them last. Equal
ranks can move between responses. A deep jump can require the entire
prefix within the 16 MiB response and 1,048,576-row limits. For an
ordinary traversal, check the terminal error even after receiving rows.
Neither provider promises a snapshot or cursor continuation after
reconnect. Never exchange cookies across APIs.

### Deployment evidence

The stock tests below qualify specific operations on released **server**
artifacts. The Go changes remain unreleased. The separate deployment
checks used these exact **development snapshots**.

| Check | CE 26.1 | CE 26.10 | CE main | Required evidence |
| --- | --- | --- | --- | --- |
| [Ordered gRPC pages](https://github.com/oracle/coherence/issues/265) | 76 | 81 | 102 | Same-stream continuation, expiry and immediate stale-token refusal after acknowledged truncate |
| [Operation guards](https://github.com/oracle/coherence/issues/266) | 77 | 82 | 104 | Serving proxy and required owners, fresh guard for the same stream, cache and operation, independent expiry permissions |
| [Subscriber position seek](https://github.com/oracle/coherence-go-client/pull/495) | 77 | 82 | 104 | Partial and drained reads, actual next delivery, committed progress and the exact suffix after Java reopens the group |

These results do not qualify an arbitrary deployment by version string.
Check every eligible route. A guarded refusal never falls back to an
unguarded request. Managed trigger installation, full Topic connectors,
remote locking and invocation services remain outside this matrix.

## Qualification matrix

Each mixed run starts a private, single-member stock **Coherence CE 26.10 build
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

The [mixed consumer](../tools/releasecheck/testdata/transport/mixed/qualification.go)
also runs with guards required against the stock server. Its probe
negotiates CacheService 2 on v1, or no discovery stream on v0. It checks
all five operation reports, refused writes and registration, unchanged
storage and a successful ordinary write. Both providers reject the
unavailable forward ordered-page operation and remain usable.

Each provider writes 257 distinct 4 KiB values (1,052,672 value bytes) to
a fresh cache. The other reads every entry and every key, then joins four
concurrent readers of disjoint batches under one deadline. Java checks
all rows in both caches. Separate held-reply checks use an independent
reader to observe the applied write before cancellation and verify that
a later replacement survives. This measures correctness under bounded
concurrency, with no throughput or latency claim.

### Installed native profiles

Four additional single-member deployments run the same
[installed native executable](../tools/releasecheck/testdata/transport/native/profiles.go)
against one stock core JAR at a time. The test checks both a service with
storage and one without, then releases the ownerless handle. It verifies
ordinary cache use after refusals, a released handle, and a restricted
key query for a stored null and an absent key in the same partition.
Java verifies storage on each member.

| CE core | Messaging / CacheService / NamedCache | Readiness | Bundled never-expire write | Maintained count |
| --- | --- | --- | --- | --- |
| 14.1.1-0-29 | 3 / 1 / 10 | Unsupported | Refused | Refused |
| 14.1.2-0-10 | 3 / 1 / 11 | True and false | Accepted | Refused |
| 15.1.1-0-6 | 3 / 2 / 12 | True and false | Accepted | Refused |
| 26.10 | 3 / 2 / 13 | True and false | Accepted | Register, query and remove |

Separate [native interoperability tests](../coherence/internal/extend/README.md)
cover changed endpoints, TLS, listener restoration, near caches, views
and lost confirmations. A single-member check cannot establish support
during a rolling upgrade. The gRPC
[server compatibility requirements](releases/v2.4.0.md#operation-compatibility-matrix)
still apply.

### Optional messaging

Opening a POF cache session alone leaves messaging disabled. On each
shared CE 26.10 deployment Java seeds a Topic group and an indexed FIFO
after the cache failure checks. A fresh installed Extend application
opts in, receives a wide integer, checks heads and explicitly commits
the delivered position. It checks FIFO order in both directions. Java
checks the remaining group count and queue contents.

| Service | Requirements and limits |
| --- | --- |
| [Extend Topics](session-transport.md#native-extend-topics) | `WithPOFMessaging()`, separately negotiated TopicService 1 and NamedTopic 1, simple subscriber. Heads do not enable position seek. Stock CE 26.10 can acknowledge a seek and stall. Verify the deployment before setting `WithVerifiedExtendSeek()`. |
| [Extend FIFO and deque](session-transport.md#native-extend-queues) | POF messaging and explicitly named, pre-indexed Java simple queue caches. Expiry requires separate verification. The installed test checks rejection of undeclared expiry, paged queues and queue readiness. |
| [gRPC messaging](../README.md#grpc-queues-and-topics) | Separate v1 services. JSON by default. POF messaging requires explicit opt-in. Check queue kinds including paged queues, expiry and subscriber operations independently. The Extend seek option applies only to native sessions. |

A seek can rewind shared durable progress. Discard receipts from the old
position on that channel. A remaining count can lag a rollback, as seen
on CE 26.1 build 77. Check the watermark and reopened deliveries before
drawing conclusions from a count.

## Reproduce from a committed checkout

Use Go 1.26 or 1.27 with race support, JDK 21, Maven, curl, Git and Python 3.9+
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
`transport.json` in the output. The last file records all six
deployments, selected class origins, JVM and Go process IDs and exit
codes, binary dependencies and the exact source and archive identities.
The runner requires Java verification and normal process exits. A timeout
fails the run and triggers cleanup.

The runner downloads the three older pinned cores from Maven Central.
To use local copies set `EXTEND_COHERENCE_V10_JAR`,
`EXTEND_COHERENCE_V11_JAR` and `EXTEND_COHERENCE_V12_JAR`.
The same SHA-256 checks apply to local copies.

CI runs this on Linux on both Go versions. For a supplemental local check,
set `EXTEND_DOTNET_PEER` to the absolute path of the
[classic .NET peer](../coherence/internal/extend/README.md) and put
`dotnet` on PATH. It reads the Go bulk write, edits and reacquires the
same parcel, then Java verifies the result.
