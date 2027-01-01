# Session channel construction

Sessions use `grpc.NewClient` with grpc-go v1.86.0. Channel allocation itself
does not perform I/O. `NewSession` still waits for its configured readiness
phase and performs Coherence cache protocol negotiation before returning.
It does not expose a lazy session or add another retry path.

The migration preserves the previous `grpc.DialContext` resolver selection.
Recognized schemes, including explicit `dns`, `passthrough`, registered
application schemes and the per-channel `coherence` NameService resolver,
remain intact. Bare or unrecognized targets use `resolver.GetDefaultScheme()`
(normally `passthrough`), rather than adopting `NewClient`'s DNS default.
The configured session address is unchanged; the internal channel target may
include that explicit fallback scheme. URI escaping and authority handling
remain grpc-go's responsibility. Production code does not change the global
resolver registry or default.

`WithLocalDNSResolution` retains the prior behavior when an explicit DNS target
uses an HTTP CONNECT proxy. TLS credentials and server name, connection backoff,
and configured interceptors continue to apply to the same channel.

`WithReadyTimeout(0)` disables the extra readiness wait. The initial RPC still
starts the connection and obeys request and caller deadlines; it does not imply
an immediate failure merely because the channel is idle or connecting. A positive
ready timeout waits for readiness within the construction context. The request
timeout and caller cancellation still bound protocol initialization. Canceling
the construction context after successful initialization does not cancel the
session's established streams; `Close` ends their lifetime. Only a missing v1
service or method selects v0. Serializer rejection and other initialization
errors remain errors.

Existing reconnect and changed-endpoint tests remain applicable to retained
handles and listener recovery. Abrupt proxy loss and graceful shutdown are
separate deployment cases: the Java #236 prerequisite still applies to graceful
shutdown. This change adds no replay of ambiguous writes and no protocol or
serializer fallback.
