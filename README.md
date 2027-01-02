# Coherence Go Client

![Coherence Go Client](https://github.com/oracle/coherence-go-client/actions/workflows/build.yaml/badge.svg?branch=main)
[![License](http://img.shields.io/badge/license-UPL%201.0-blue.svg)](https://oss.oracle.com/licenses/upl/)
[![Security Rating](https://sonarcloud.io/api/project_badges/measure?project=oracle_coherence-go-client&metric=security_rating)](https://sonarcloud.io/summary/new_code?id=oracle_coherence-go-client)

[![Go Report Card](https://goreportcard.com/badge/github.com/oracle/coherence-go-client)](https://goreportcard.com/report/github.com/oracle/coherence-go-client)
[![GitHub release (latest by date)](https://img.shields.io/github/v/release/oracle/coherence-go-client)](https://github.com/oracle/coherence-go-client/releases)
<a href="https://pkg.go.dev/github.com/oracle/coherence-go-client/v2/coherence"><img src="https://pkg.go.dev/badge/go get github.com/oracle/coherence-go-client.svg" alt="Go Reference"></a>

The Coherence Go Client connects Go applications to a Coherence cluster
over gRPC by default. An experimental [per-session Extend option](docs/session-transport.md)
supports a limited set of POF cache operations with direct or NameService
routing, TLS and connection recovery. Extend plaintext is limited to numeric loopback.
See [using both transports in one application](docs/transport-consumers.md)
for migration steps, [operation support](docs/transport-consumers.md#operation-support)
and the installed module checks.

> [Coherence](https://coherence.community/) is a scalable, fault-tolerant, cloud-ready, distributed platform for building grid-based applications and reliably storing data. The product is used at scale, for both compute and raw storage, in a vast array of industries such as critical financial trading systems, high performance telecommunication products and eCommerce applications.

#### gRPC features

* Familiar Map-like interface for manipulating cache entries including but not limited to:
  * `Put`, `PutWithExpiry`, `PutIfAbsent`, `PutAll`, `Get`, `GetAll`, `Remove`, `Clear`, `GetOrDefault`, `Replace`, `ReplaceMapping`, `Size`, `IsEmpty`, `ContainsKey`, `ContainsValue`, `ContainsEntry`
  * [Explicit bulk and conditional expiry](docs/extend-migration.md#server-compatibility-and-expiry) on v0 and verified v1 proxies via `PutAllWithExpiry` and `PutIfAbsentWithExpiry` for JSON and POF
* Cluster-side querying, aggregation and filtering of map entries
* [Streaming queries and server-side ordering](test/pof/README.md#streaming-queries-and-server-side-ordering) with JSON or POF, independent range bounds, [filtered query pages](test/pof/README.md#filtered-query-pages), [ordered gRPC pages](docs/query-paging.md#ordered-grpc-pages) and [cancellable paged iterators](test/pof/README.md#paged-iteration)
* Cluster-side manipulation of map entries using EntryProcessors
* Registration of listeners to be notified of:
  * mutations such as insert, update and delete on Maps, including [projected map events](test/pof/README.md#projected-map-events)
  * map lifecycle events such as truncated, released or destroyed
  * session lifecycle events such as connected, disconnected, reconnected and closed 
* Support for storing Go structs as JSON as well as the ability to serialize to Java objects on the server for access from other Coherence language API's 
* Opt-in [native POF serialization for map and cache data](test/pof/README.md#operation-matrix) with explicit Go struct mappings and a [Java interoperability example](test/pof/README.md#sharing-an-account-across-java-and-go). Sessions default to JSON.
* [POF value types and indexed records](test/pof/README.md#pof-value-types) with primitive arrays, signed 128-bit integers, [exact decimals and uniform containers](test/pof/README.md#tagged-and-uniform-values), calendar values, owned frames and optional [near-cache refresh or invalidation](test/pof/README.md#pof-near-cache-configuration).
* [Key extraction and POF paths](test/pof/README.md#key-extraction-and-pof-paths) for projections, filters, indexes, aggregation and updates to individual binary fields.
* [POF vector search](test/pof/README.md#pof-vector-search) with float, signed-byte and bit vectors, document chunks and binary quantization indexes on Coherence AI servers.
* [Numeric aggregation](docs/json-numeric-aggregators.md) with explicit Long and Double operations in JSON and POF, and comparator-based extrema in both formats. JSON primitive operations require the qualified server aliases described in that guide.
* [Server-maintained aggregates](test/pof/README.md#continuous-aggregation) with explicit registration, query and removal on CacheService protocol 2 and compatible storage members.
* [Independent near-cache readers](test/pof/README.md#independent-near-cache-readers) for typed values and encoded POF frames, each with its own capacity, expiry, statistics and lifetime.
* FIFO, paged and double-ended queues, and topics with publishers and durable subscriber groups. See [messaging support](#messaging-transport).
* Full support for Go generics in all Coherence API's
* Opt-in [session gRPC interceptors](docs/session-interceptors.md) for unary calls and stream creation
* Opt-in [bounded client RPC metrics](docs/rpc-metrics.md), with application-owned export and no metrics server

#### Requirements

* Coherence CE 22.06.4+, 25.03+ or Coherence 14.1.1.2206.4+ Commercial edition with a configured [gRPCProxy](https://docs.oracle.com/en/middleware/standalone/coherence/14.1.1.2206/develop-remote-clients/using-coherence-grpc-server.html).
* Go 1.26 or later

These are baseline requirements. Individual operations can require a separately
qualified server deployment; see [server compatibility](docs/extend-migration.md#server-compatibility-and-expiry).
For the next client release, see the [v2.4.0 preparation notes](docs/releases/v2.4.0.md),
including migration changes since v2.3.1. Preparing the release does not publish its tag.

Building the Java test fixtures for the default Coherence CE `27.01-SNAPSHOT` requires JDK 21.

> Note: If you wish to use Go versions < 1.23 you can use v2.0.0 of the client.

#### Cancelling cache operations

For v1 `NamedMap` and `NamedCache` requests, one deadline covers connection readiness,
waiting for the writer, and the terminal reply. Without a caller deadline the session request timeout applies.
A request cancelled before dispatch sends nothing. Once a write has started, cancellation or a lost connection
can leave its outcome unknown. The client retires the request without replaying it or cancelling sibling calls.
Check the server state before deciding whether to retry.

A unary result is available only after the matching `Complete`. A stream can yield rows and then report an
error. Check the terminal error before treating a scan as complete.

#### Messaging transport

See the [runnable topic example](examples/topics/README.md) for a publisher,
durable-group subscriber, explicit commits and cleanup.

For native Extend, enable [POF Topics](docs/session-transport.md#native-extend-topics)
explicitly. The adapter negotiates the two topic protocols separately from caches.
`SubscriberHeads` returns retained page boundaries on owned, populated channels.
[Position seek on Extend](docs/session-transport.md#subscriber-heads-and-position-seek)
requires `WithVerifiedExtendSeek()` after a deployment check. Seeking backwards
can roll back a durable group's progress.
[Cache-backed FIFO queues and deques](docs/session-transport.md#native-extend-queues)
also require an explicit list of verified, Java-provisioned cache names.
Paged queues require gRPC.
The stream limits and server matrix below apply to gRPC.

##### gRPC queues and topics

Queues and topics use separate v1 service streams on the session connection. JSON is the default.
For [typed POF messaging](test/pof/README.md#portable-messaging), supply both
`coherence.WithFormat("pof")` and `coherence.WithPOFMessaging()` when opening the session.
Each operation shares one context deadline across service initialization, sending and the terminal reply.
An already cancelled call is never dispatched. After dispatch, a cancellation, timeout or connection loss can leave
the outcome unknown. The client does not replay the operation. Check application state before retrying an
offer, poll, publish, receive, commit or destroy.

Each stream admits up to 256 pending requests with a combined 16 MiB budget for queued or sending requests
and retained response payloads. A limit violation returns `ErrMessagingBusy`. If it occurs while processing a
reply the operation may already have taken effect. After service loss, acquire new handles explicitly.
A queue failure leaves topics and caches usable when their streams remain healthy. Closing the session retires
all handles. A lifecycle notification never acknowledges a request.

When another session destroys a queue, the old handle becomes unusable. Acquire the name again to get
a fresh handle. Some proxies retain destroyed IDs on the observing stream, so new acquisitions use a
fresh queue stream. Other queues and pending requests keep their existing stream until they finish.

A successful topic publish includes the assigned channel and opaque position. For one channel per batch,
use `coherence.PublishBatch(ctx, pub, values)`. The publisher chooses a channel once for the whole batch.
The client accepts up to `publisher.MaxBatchValues` (65,536) values subject to the service byte budget.
A returned slice follows input order. Inspect it even on error. A non-nil entry carries the server's reported
position. The server can include per-value errors in its accepted count, so count only the returned
positions as confirmed publications. `errors.Is(err, coherence.ErrTopicFull)` signals capacity pressure.
Resolve inconsistent replies (`ErrInvalidPublishResult`) or missing positions before deciding whether to
retry. Closing a publisher stops new publishes. Already dispatched calls still await their own replies or deadlines.

Simple subscribers do not expose a non-consuming peek on the v1 service. `Peek` returns
`coherence.ErrPeekUnsupported` without reading or committing. Use `Receive` for delivery.
Manual subscribers commit an explicit channel and position. For durable groups, an uncommitted message
can be redelivered on a new subscriber. With automatic commits the client decodes the entire batch,
then commits the last received position on each channel. On failure `Receive` returns the decoded batch
and a `*subscriber.AutoCommitError`. Inspect `Confirmed` and the failed `Channel` before taking action.
A failure can leave an uncertain outcome on that channel. Subsequent channels are left uncommitted.

##### Messaging capabilities

The following CE builds were exercised with a native Java peer and the Go gRPC client.

| CE build | FIFO, paged and deque with insertion index | Per-offer expiry | TopicService |
| --- | --- | --- | --- |
| 14.1.2-0-10 | Yes | Unavailable | Init returns FailedPrecondition |
| 15.1.1-0-6, 26.1.0-0-0, 26.10, 27.01 snapshot 78 | Yes | Both ends of a deque and FIFO tails | Yes |

Use `coherence.Append(ctx, q, value, ttl)` or `coherence.Prepend(ctx, deque, value, ttl)` for the
signed 64-bit insertion index. Zero is a valid index. Use zero TTL for the queue default, a positive
whole number of milliseconds for expiry, or `coherence.QueueExpiryNever`. On 14.1.2.0.10 a nonzero TTL
returns `ErrQueueExpiryUnsupported`. Other unrecognized requests surface the server error. The client
never substitutes a plain offer for an unsupported expiry.

Use the following functions with a live handle. Each call observes the service at the time of that request.
Group membership and ownership can change between calls.

| Handle | Package functions |
| --- | --- |
| NamedTopic | `ChannelCount`, `SubscriberGroups`, `RemainingMessages` for a durable group and optional channel list |
| Subscriber | `OwnedChannels`, `SubscriberHeartbeat`, `SubscriberHeads`, `LastCommitted`, `IsPositionCommitted`, `Seek`, `ReceiveWait` |

The simple subscriber's `Receive` may return an empty batch. `ReceiveWait(ctx, sub)` waits under one
deadline, backing off only after a successful empty reply. Use an explicit context deadline for a longer wait.
`Seek` takes a channel and opaque position and returns the actual position and next head. Serialize
application processing and explicit commits around a seek. Check server positions before resuming after
a disconnect. The service can change ownership and redeliver uncommitted values.

The Go API uses v1 simple subscribers. It exposes explicit heartbeats and synchronous publish capacity
feedback. It has no client-side backlog queue, automatic replay, general blocking queue adapter, collection
iterator or full subscriber connector. A topic-proxy GetTails request failed on the tested builds and
is outside this API.

#### <a name="start"></a> Starting a gRPC enabled Coherence cluster

Before testing the Go client, you must ensure a Coherence cluster is available. 
For local development, we recommend using the Coherence CE Docker image; it contains 
everything necessary for the client to operate correctly.

```bash
docker run -d -p 1408:1408 -p 30000:30000 ghcr.io/oracle/coherence-ce:25.03.2
```

## Installation

```bash
go get github.com/oracle/coherence-go-client/v2@latest
```

## <a name="doc"></a>Documentation

* [Moving cache workloads from Extend to Go](docs/extend-migration.md)
* [Scoped Concurrent API assessment and remote prerequisites](docs/concurrent-assessment.md)
* [Go Client API Reference for Oracle Coherence](https://pkg.go.dev/github.com/oracle/coherence-go-client/v2/coherence)
* [FAQ Page](https://github.com/oracle/coherence-go-client/wiki/FAQ)
* [Troubleshooting Guide](https://github.com/oracle/coherence-go-client/wiki/Troubleshooting)

## <a name="examples"></a>Examples

For a comprehensive set of Go client API examples, please see [examples](examples).

The following example connects to a Coherence cluster running gRPC Proxy on default
port of 1408, creates a new `NamedMap` with key `int` and value of a `string` and
issues `Put()`, `Get()` and `Size()` operations.

> Note: Keys and values can also be Go `structs`. See detailed examples [here](examples#basic).

```go
package main

import (
    "context"
    "fmt"
    "github.com/oracle/coherence-go-client/v2/coherence"
)

func main() {
    var (
        value *string
        ctx   = context.Background()
    )

    // create a new Session to the default gRPC port of 1408
    session, err := coherence.NewSession(ctx, coherence.WithPlainText())
    if err != nil {
        panic(err)
    }
    defer session.Close()

    // get a NamedMap with key of int and value of string
    namedMap, err := coherence.GetNamedMap[int, string](session, "my-map")
    if err != nil {
        panic(err)
    }

    // put a new key / value
    if _, err = namedMap.Put(ctx, 1, "one"); err != nil {
        panic(err)
    }
	
    // get the value for key 1
    if value, err = namedMap.Get(ctx, 1); err != nil {
       panic(err)
    }
    fmt.Println("Value for key 1 is", *value)

    // update the value for key 1
    if _, err = namedMap.Put(ctx, 1, "ONE"); err != nil {
        panic(err)
    }

    // get the updated value for key 1
    if value, err = namedMap.Get(ctx, 1); err != nil {
        panic(err)
    }
    fmt.Println("Updated value is", *value)

    // remove the entry
    if _, err = namedMap.Remove(ctx, 1); err != nil {
        panic(err)
    }
}
```

## Help

We have a **public Slack channel** where you can get in touch with us to ask questions about using the Coherence Go client as well as give us feedback or suggestions about what features and improvements you would like to see. We would love
to hear from you. To join our channel,
please [visit this site to get an invitation](https://join.slack.com/t/oraclecoherence/shared_invite/enQtNzcxNTQwMTAzNjE4LTJkZWI5ZDkzNGEzOTllZDgwZDU3NGM2YjY5YWYwMzM3ODdkNTU2NmNmNDFhOWIxMDZlNjg2MzE3NmMxZWMxMWE).  
The invitation email will include details of how to access our Slack
workspace.  After you are logged in, please come to `#coherence` and say, "hello!"

If you would like to raise an issue please see [here](https://github.com/oracle/coherence-go-client/issues/new/choose).

You may also find your question is already answered on our [FAQ](https://github.com/oracle/coherence-go-client/wiki/FAQ) or
[troubleshooting](https://github.com/oracle/coherence-go-client/wiki/Troubleshooting) Wiki.

## Contributing

This project welcomes contributions from the community. Before submitting a pull request, please [review our contribution guide](./CONTRIBUTING.md)

## Security

Please consult the [security guide](./SECURITY.md) for our responsible security vulnerability disclosure process.

## License

Copyright (c) 2024 Oracle and/or its affiliates.

Released under the Universal Permissive License v1.0 as shown at
<https://oss.oracle.com/licenses/upl/>.

