# Publish and consume topic messages

This example publishes JSON strings, then consumes them in a separate process
through a named durable subscriber group. It uses the public Go topic APIs.

Run from the repository root with a Go version supported by this checkout and a
gRPC-enabled Coherence cluster exposing **TopicService**. TopicService is a
separate v1 service; selecting the cache protocol does not enable it. See the
[tested messaging capabilities](../../README.md#messaging-capabilities) and
[cluster setup](../../README.md#start). An unsupported service returns an error;
the example does not substitute cache operations.

## Run

Use a new topic/group pair for each demonstration, with no other publishers or
subscribers using that group. The address defaults to `localhost:1408` and can
be set explicitly:

```bash
export COHERENCE_SERVER_ADDRESS=localhost:1408
export TOPIC=go-topic-demo
export GROUP=demo-readers

go run ./examples/topics -mode publish -topic "$TOPIC" -group "$GROUP" -count 10
go run ./examples/topics -mode subscribe -topic "$TOPIC" -group "$GROUP" -count 10
```

The publisher creates the durable group **before** publishing and exits after
all ten publications are confirmed. This lets the subscriber start later. The
default publisher ordering keeps this publisher's messages on one channel; it
does not establish a global order across publishers or channels.

Expected output includes ten `published` lines, followed by ten `received` and
ten `committed` lines from the second command:

```text
published value="message-1" channel=<assigned channel> position=<opaque position>
...
received value="message-1" channel=<same channel> position=<same position>
committed channel=<same channel> position=<same position>
...
```

Positions are server-assigned opaque values. Pass the received channel and
position to `Commit`; do not construct or advance positions yourself. This
example prints each value as its processing step and then commits it. Replace
that print with successful application processing before committing. Auto-commit
is intentionally disabled.

Each command has a one-minute overall deadline, configurable with `-timeout`.
Ctrl-C cancels it. `ReceiveWait` waits through successful empty responses; an
empty batch is not the end of the topic. If fewer messages are available than
`-count`, the subscriber exits with an error when its deadline expires.
Resources receive a separate five-second close deadline each, so cleanup can
continue briefly after cancellation.

Plaintext is the default for this local-development example. For a TLS-enabled
server, pass `-plaintext=false` and configure the existing client TLS environment
variables (`COHERENCE_TLS_CERTS_PATH`, and client certificate/key when required).
See [session TLS configuration](../../coherence/session.go). This example does
not disable certificate validation.

## Processing and cleanup

- A non-nil publish status confirms that value's channel and position, even when
  accompanied by an error such as capacity pressure. The example reports the
  status before stopping on the error.
- A timeout, cancellation or connection loss after dispatch can leave a publish,
  receive or commit outcome unknown. The example stops without replaying it.
  Inspect application state and server positions before deciding what to retry.
- Uncommitted group messages can be redelivered to a new subscriber. Processing
  should be idempotent; committing a position is not an exactly-once transaction
  with external application side effects.
- Publishers and subscribers are closed explicitly, followed by the local topic
  handle and session. Closing them does not remove the durable group. Following
  service loss, acquire new handles explicitly; no durable reconnect recovery is
  demonstrated here.

After a successful demonstration, remove **only this demonstration's group**:

```bash
go run ./examples/topics -mode cleanup -topic "$TOPIC" -group "$GROUP"
```

Cleanup removes the group's subscription and any pending messages for it. It
does not destroy the topic or other groups. Do not use it as error recovery or
against a group another application still needs. Re-running the publisher adds
another set of messages, including the same example values.

## Verification

The existing `CI Topics` matrix runs this example through its topic E2E suite.
It starts separate publisher and subscriber processes, checks exact values and
matching publish/receive/commit positions, checks the retained and remaining
message counts, exercises the empty receive deadline, and verifies explicit group
cleanup. Its unique test topic is destroyed afterward.

With a local plaintext TopicService cluster, run the same check directly:

```bash
GO_TOPIC_EXAMPLE_TEST=1 go test -v -count=1 ./examples/topics
```

The general examples runner excludes this directory because older cache-capable
servers do not necessarily provide TopicService.
