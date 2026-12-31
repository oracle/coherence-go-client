# Remote locks and InvocationService

Applications migrating from Extend should first identify the operation they
use. For example, a single conditional cache update can run as an entry
processor. Holding a key across several calls requires a server that recognizes
the holder for the whole critical section.

## Remote client behavior

| Operation | C++ and .NET Extend clients | Go with the published Coherence gRPC services |
| --- | --- | --- |
| Try to acquire a key | Send a lock request with zero wait. The key need not exist. The reply is a Boolean. | No acquire request. |
| Wait for a key | Positive waits are milliseconds. A wait of −1 permits indefinite blocking. | No lock wait or cancellation endpoint. A gRPC deadline limits the caller's wait for an RPC. |
| Unlock a key | Send its key. The holder can release it even if the mapping is absent. The reply is a Boolean. | No release request or owner token. |
| Lock the entire map | Both remote implementations reject the all-keys sentinel. | No corresponding operation needed for these clients. |
| Run an invocable | Send one non-null task over the connected channel and wait for a response. | No invocation service endpoint. |
| Choose members | Both reject any supplied member collection, including an empty collection. | Directed fan-out is outside this migration target. |
| Return results | The client puts the single reply under its **local member** in a one-entry map. Request failures can reach the caller directly. | No equivalent task reply or local-member mapping. |
| Process cache entries | Separate cache operation. | Invoke and InvokeAll target entries using a server-supported processor. They cannot submit an arbitrary invocable. |

The remote implementations narrow the general interfaces. See the
[C++ lock requests](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L479-L519),
[C++ wait and ownership rules](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/include/public/coherence/util/ConcurrentMap.hpp#L36-L93),
[.NET remote lock methods](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteNamedCache.cs#L1186-L1275)
and [.NET wait and ownership rules](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Cache/IConcurrentCache.cs#L29-L89).
For task destination and result construction see
[C++ query](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteInvocationService.cpp#L38-L63)
and [.NET Query](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteInvocationService.cs#L90-L115).

## What the proxy accepts

The reference point is [Coherence CE 27.01 source e696aa9c](https://github.com/oracle/coherence/tree/e696aa9c434b37dd59a559113251845577bfb635)
and the published snapshot artifacts below. Check both the schemas and
the protocols registered by the proxy when assessing another deployment.

* The [v0 cache interface](../proto/services_grpc.pb.go#L72) has 29 RPCs.
* The [v1 proxy interface](../proto/v1/proxy_service_v1_grpc.pb.go#L36)
  carries a bidirectional subChannel. The proxy registers CacheService,
  QueueService and TopicService. The v1 request enums contain 30, 15 and
  28 entries respectively, counting Unknown. Cache
  [Invoke](../proto/v1/cache_service_messages_v1.pb.go#L120) is entry
  processing. Negotiating CacheService protocol 2 enables
  [continuous aggregation](../proto/v1/cache_service_messages_v1.pb.go#L218)
  with compatible owners. None of these services defines a remote lock or
  task submission request.

To repeat the inventory, inspect services.proto, proxy_service_v1.proto
and the cache, queue and topic service message enums in the first source JAR.
In the second, read META-INF/services/com.oracle.coherence.grpc.GrpcServiceProtocol.
The matching artifacts are available under the Coherence CE Maven group.

| Source JAR | SHA-256 |
| --- | --- |
| coherence-grpc-27.01-20261230.051129-86-sources.jar | 87e86490c084f06622ef52125ac35ab01d7eb0e86f5af5f5b7bff5d52e6d5b2a |
| coherence-grpc-proxy-common-27.01-20261230.051129-86-sources.jar | 644c310a12713dd574166c01107f32f6f969d9498f54065dba2d6a8cac27b81c |

This is a source and protocol assessment. Those artifacts supply no request
to run in an interoperability test for either service. A custom proxy would
need its own explicit contract. Cache access, a successful session or a
working topic alone cannot establish support.

## Migration and proposed follow-up

Prefer a conditional mutation or a server-side processor when one entry
operation can express the entire update. Check the outcome before retrying
after a disconnect. For a multi-call invariant use a coordinator with a
defined loss and fencing policy. A Go mutex protects only its own process.
A sentinel value or an expiring entry alone cannot fence a previous owner.

**Remote locks.** Both [C++](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L2931)
and [.NET](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteNamedCache.cs#L1454-L1460)
warn about deprecated remote locking. Defer a new API unless an application
requires it. The existing request signatures do not fully specify ownership
after disconnect or reentrancy.

1. Java would first need to negotiate acquire and release, define an owner,
   scope it to service, cache and key, and specify reentrancy and hold counts.
   Specify owner loss, lease expiry, fencing and cleanup when cancellation
   races a grant. Distinguish contention from an unknown outcome.
2. Go could then expose an explicit handle independent of goroutine identity.
   Invalidate it on owner loss. Never silently reacquire on reconnect.
3. Qualify two competing sessions on absent and present keys, waits, wrong
   owners, repeated acquire and release, canceled grants, failover and late
   unlocks against a replacement owner.

**InvocationService.** Start with one synchronous proxy task if a concrete
task cannot be represented by a cache processor.

1. Java would need a negotiated service with authorized, registered task
   identifiers, bounded arguments and results, explicit serializer choices,
   failure reporting and a contract for cancellation after dispatch.
2. Go would need to validate the negotiated capability and task schema,
   correlate the terminal reply, and expose a single result with documented
   identity. Reject unsupported member selection locally. Do not serialize
   executable code or replay tasks with an unknown outcome.
3. Verify one invocation against an independent Java witness, including
   null results, a denied task, a task error, a lost reply after a side
   effect, cancellation and continued use of unrelated operations.

Neither proposal adds a public Go operation. Keep existing cache, queue
and topic negotiation independent of any future service.

The [managed remote-operation proposal](managed-remote-operations-proposal.md)
details durable trigger ownership and reconciliation, the reasons to defer
locking, and the separate status contract needed for registered proxy tasks.
These remain upstream service requirements rather than implemented APIs.
