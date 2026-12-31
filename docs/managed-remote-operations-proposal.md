# Proposal: ownership of managed remote operations

Status: a service-contract assessment for [Go #421](https://github.com/oracle/coherence-go-client/issues/421). It adds no managed-trigger, lock or proxy-task API. Server protocol review and publication qualification precede any implementation in Go, Python or JS.

The first useful increment is a managed trigger registry with durable ownership and reconciliation. Remote locking is deferred unless a concrete application requires it. A proxy task service is separately justified by work that cannot be expressed as an entry processor. These services must not be inferred from cache access, listener registration or successful proxy initialization.

## Current remote boundaries

| Area | Established behavior | Missing contract |
| --- | --- | --- |
| Triggers | Low-level registration/removal sends the serialized trigger. A retained two-session probe observed a trigger remaining effective after installer close until explicit matching removal. | Durable registration identity, owner checks, authoritative status and conditional removal. The probe did not establish indefinite persistence or reference counting. |
| Key locks | C++/.NET remote clients send lock/unlock requests; they reject the all-keys sentinel and warn that remote locking is deprecated. | Assessed gRPC services have no acquire/release request or owner token. General Java interface documentation does not define a new remote ownership model. |
| Proxy invocables | C++/.NET send one non-null invocable and reject any supplied member collection. They return the single result under their local member identity. | Assessed gRPC services have no invocation-service endpoint. Cache Invoke/InvokeAll are entry processing. |
| Logical near-cache deletes | Extend's logical policy filters synthetic deletes. Go evicts on observed deletes. | No event flag establishes that reloading will yield the identical value or preserve the intended remaining lifetime. |

See the existing [remote-service assessment](extend-services.md) and [trigger/lifetime evidence](near-and-trigger-lifecycle.md#trigger-ownership). Ordinary listener recovery and independent reader lifetimes remain unchanged.

## Proposed managed-trigger registry

Use an administrative owner that outlives a session, plus a server-assigned registration identity and revision. Scope every record to cluster/service/scope and **cache incarnation**, target, exact serializer and immutable rule representation. A same-named recreated cache is a different target. Retain enough exact configuration to explain and audit the rule without depending on a mutable client object or ephemeral listener ID.

The initial contract should use exclusive administrative ownership. An equal legacy or independently installed rule is a conflict, not evidence that this owner installed it. Do not infer ownership from rule equality. Sharing or adopting an existing rule requires an explicit later administrative contract; it cannot be implemented by one client silently removing and reinstalling an equal trigger.

The minimum service operations are conceptual requirements, not proposed protobuf numbers:

| Operation | Required outcome |
| --- | --- |
| Install | Request includes a stable operation ID, owner identity, expected cache incarnation and immutable rule/configuration. Return registration ID, revision and authoritative active state only when the rule is effective. |
| Status / inventory | Resolve an operation ID or registration ID after a lost acknowledgement; return owner, target incarnation, revision, active/removing/removed/conflict state and rule identity within the caller's authority. |
| Remove conditionally | Require registration ID, owner and expected revision/incarnation. Return removed/already removed or a conflict; a stale request cannot remove a replacement registration. |
| Transfer or replace | Deferred initially. A later operation must compare the current owner/revision and define any interval in which neither or both rules are effective. |

The registry must be authoritative for the real installed trigger, not merely a record written before a separate uncoordinated install. Java must define atomicity or recovery reconciliation between registry state and cache-service state, including ownership transfers and storage failover. If that cannot be guaranteed, expose an explicit unresolved state and withhold an active/removed confirmation. Durable operation-ID retention and reconciliation windows must be bounded and documented; a duplicate operation outside that retention window must not be mistaken for a known prior success.

Do not make session closure remove a durable rule implicitly. A managed handle's Close may request conditional removal if its API says so, but lost acknowledgement or failed cleanup remains visible and recoverable after process exit. Persist unresolved operation/registration IDs for administration. Reconnect performs status lookup against the same resource incarnation; it never blindly installs or removes again. If status cannot be established, retain unknown outcome and stop dependent mutations. Behavioral probes are not a replacement for authoritative ownership inventory in a shared production cache.

A lease is an alternative, separately negotiated policy. If offered, the server owns lease time and expiration; clients must know whether expiration removes the actual rule and how renewal races with removal or a new owner. An expired owner cannot renew, remove or replace a new registration by sending an old revision. Lease expiry cannot be described as rolling back writes already processed under the rule.

## Deferred key-lock contract

Existing C++ and .NET APIs support a present or absent key, zero wait for immediate attempt, positive millisecond wait and −1 indefinite wait. Their remote implementations reject locking the entire map. They do not justify a client-emulated lock using a Go mutex, sentinel value or expiring cache entry.

Only pursue a gRPC lock service for a documented multi-call invariant that cannot be expressed by a single entry processor. Before adding acquire/release, Java must define the ownership scope, cache incarnation, reentrancy/hold count, lease or disconnect behavior, waiting cancellation, grant acknowledgement and authoritative status after a lost reply. A lease alone is insufficient: stale holders must be fenced by every protected operation. Ordinary cache writes that do not carry or validate the ownership token cannot be advertised as protected by that new service.

A future client handle must use explicit owner identity, not goroutine, Python task or JavaScript callback identity. It must expose contention separately from an unknown grant or release, invalidate on confirmed ownership loss, and never reacquire on reconnect automatically. Late cancellation/release must not affect a replacement owner. All-key locking and arbitrary member selection remain out of scope. No new lock API is recommended by this assessment.

## Optional proxy-task service

The remote Extend comparison is one task at the connected service, not arbitrary cluster fan-out. If a concrete task cannot use entry processing, propose an independently negotiated service with registered task identifiers, versioned argument/result schemas, explicit serializer choices, caller authorization, bounded execution and result sizes, and request-correlated terminal outcomes. A registered task interface should not mean transmitting executable code.

Require a stable submission ID and authoritative status for any task that can have side effects. Return distinct accepted/running/completed/failed/cancel-requested/cancelled/unknown outcomes. Document result retention and the point at which a result is no longer available. Cancellation after dispatch is a request; it is not proof that no side effect occurred. A lost terminal response must not trigger automatic task replay. If duplicate submission is supported, Java must specify its scope and retention before clients rely on it.

Return one result with explicit execution identity; do not manufacture the Extend clients' local-member result-map identity as a claim about the actual executor. Preserve explicit null as a valid result. Initially reject directed member selection. Cache, queue and topic operations must remain usable while a task waits, fails or is cancelled.

## Acceptance and ownership decisions

For managed triggers, qualify two competing owners, duplicate operation IDs, equal legacy rules, lost install/removal acknowledgements, restart and failover, cache destroy/recreate, stale revision removal and unresolved shutdown cleanup. An independent peer must observe the rule while active and its absence after confirmed removal. Verify that one owner's removal never removes another owner's rule. Test actual backend/registry reconciliation rather than only response labels.

For any future locks, qualify absent/present keys, contention, wrong owners, reentrancy if offered, expired owners, cancelled grants, lost replies, failover and stale unlock against a replacement owner. Demonstrate enforcement at every protected write path. For tasks, qualify null results, denied/unknown task IDs, malformed arguments, execution errors, a lost reply after a side effect, cancellation races, retained status and sibling operations.

Java review must settle registry/backend atomicity, exclusive-owner conflicts and operation-ID retention before managed clients can proceed. Lock demand remains unestablished and is deferred. A task service needs a named application use case and a reviewed execution/status contract. Logical delete suppression remains a separate data-freshness policy: synthetic/priming/expiry metadata alone does not qualify retaining stale entries. #421 remains open for the upstream service work after this assessment is reviewed.

## Evidence baseline

The local source files matched exact C++ `7e496a1f9b077fd79966e16470776262f3fd12f8` and .NET `4fc55aab3a87d8834cd73310e4d26e258a1ded8e` commits: [C++ key requests](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L479), [C++ trigger requests](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteNamedCache.cpp#L750), [.NET lock methods](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteNamedCache.cs#L1184), [C++ invocation](https://github.com/oracle/coherence-cpp-extend-client/blob/7e496a1f9b077fd79966e16470776262f3fd12f8/src/coherence/component/net/extend/RemoteInvocationService.cpp#L38) and [.NET invocation](https://github.com/oracle/coherence-dotnet-extend-client/blob/4fc55aab3a87d8834cd73310e4d26e258a1ded8e/src/Coherence/Net/Impl/RemoteInvocationService.cs#L90).

For the retained CE90 publication, `coherence-grpc-27.01-20261231.011330-90-sources.jar` SHA-256 is `d9c01151bc2d11ed17e71a9ed10de4871bb3b40196a0724d10598cdf4e4310c4`; it contains eight protocol schemas. The proxy-common source JAR SHA-256 is `6b739977de7fcc8150eb6e0541a24a107fa221f2efcee1e24968205884598d8c`. Its GrpcServiceProtocol provider inventory matches the binary JAR and lists CacheService, QueueService and TopicService implementations only. Existing [MapListenerRequest](../proto/v1/cache_service_messages_v1.pb.go#L1295) carries the trigger and subscription/filter information, not the durable owner/revision/status operations proposed here. This is a bounded inventory of that publication, not a universal statement about future or custom services. No runtime or interoperability test was run for this assessment.
