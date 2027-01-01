/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RPCOutcome describes completed RPCs with one canonical gRPC status code.
type RPCOutcome struct {
	Code      codes.Code
	Completed uint64
	// DurationSeconds is the sum of completed RPC durations in seconds.
	// For a streaming RPC this measures the stream lifetime, not each operation.
	DurationSeconds float64
}

// RPCMetric is a detached snapshot for one method and RPC type.
type RPCMetric struct {
	// Method is a known full Coherence gRPC method, or "unknown".
	Method string
	// Type is "unary", "client_stream", "server_stream" or "bidi_stream".
	Type    string
	Started uint64
	Active  uint64
	// Outcomes contains only observed completion codes, in numeric code order.
	// Started equals Active plus the sum of Outcomes.Completed.
	Outcomes []RPCOutcome
}

type rpcMetricKey struct{ method, typ string }

const rpcMetricCodeCount = int(codes.Unauthenticated) + 1

type rpcMetricCounters struct {
	started, active uint64
	completed       [rpcMetricCodeCount]uint64
	duration        [rpcMetricCodeCount]float64
}

// RPCMetrics collects bounded, exporter-neutral gRPC call statistics through
// session interceptors. The zero value is ready for use. A collector can be
// shared across sessions and supports concurrent calls and snapshots. Do not
// copy a collector after first use.
//
// Only fixed Coherence methods (plus an unknown bucket), four RPC types and
// canonical gRPC codes identify statistics. No requests, responses, addresses,
// credentials, metadata or error text are retained. There is no exporter,
// background polling, histogram, reset or automatic metrics server.
//
// These are RPC statistics: a v1 subchannel may carry many operations and error
// envelopes without ending its RPC. Stream creation includes negotiation probes
// and replacement streams. Calls are not transport attempts or retry counts.
type RPCMetrics struct {
	mu   sync.Mutex
	rows map[rpcMetricKey]*rpcMetricCounters
}

// NewRPCMetrics creates an empty collector. Install its interceptors explicitly
// with WithUnaryInterceptors and WithStreamInterceptors. Put the metrics hooks
// first to include refusals from subsequent application interceptors.
func NewRPCMetrics() *RPCMetrics { return &RPCMetrics{} }

// UnaryClientInterceptor measures one invocation through the remaining chain.
// It preserves the context, options, arguments, returned error and retry policy.
func (m *RPCMetrics) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		finish := m.begin(method, "unary")
		err := next(ctx, method, req, reply, cc, opts...)
		finish(err)
		return err
	}
}

// StreamClientInterceptor measures stream creation through terminal RPC status.
// It returns the original stream and does not call Context, SendMsg, RecvMsg or
// CloseSend. Other interceptors must forward the call options to gRPC.
//
// Internally this uses grpc.OnFinish, an experimental API in the pinned gRPC
// dependency, to observe the native terminal status including cancellation and
// connection closure without an additional receive. Successful half-close and
// transport SendMsg EOF are not completion signals. Existing OnFinish callbacks
// are preserved. Creation failure and native completion cannot count twice.
func (m *RPCMetrics) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		finish := m.begin(method, rpcMetricType(desc))
		owned := make([]grpc.CallOption, len(opts), len(opts)+1)
		copy(owned, opts)
		owned = append(owned, grpc.OnFinish(finish))
		stream, err := next(ctx, desc, cc, method, owned...)
		if err != nil {
			// An inner interceptor may fail before gRPC sees the callback.
			finish(err)
		}
		return stream, err
	}
}

// Snapshot returns owned statistics, sorted by method and type. Mutating any
// returned record or outcome cannot affect the collector. Only observed
// method/type pairs and completed codes are included. The snapshot is coherent
// across rows; calls can continue while its returned values are read or exported.
func (m *RPCMetrics) Snapshot() []RPCMetric {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]RPCMetric, 0, len(m.rows))
	for key, row := range m.rows {
		metric := RPCMetric{Method: key.method, Type: key.typ, Started: row.started, Active: row.active}
		for code, count := range row.completed {
			if count != 0 {
				metric.Outcomes = append(metric.Outcomes, RPCOutcome{Code: codes.Code(code), Completed: count, DurationSeconds: row.duration[code]})
			}
		}
		result = append(result, metric)
	}
	slices.SortFunc(result, func(a, b RPCMetric) int {
		if order := cmp.Compare(a.Method, b.Method); order != 0 {
			return order
		}
		return cmp.Compare(a.Type, b.Type)
	})
	return result
}

func (m *RPCMetrics) begin(method, typ string) func(error) {
	start := time.Now()
	key := rpcMetricKey{rpcMetricMethod(method), typ}
	m.mu.Lock()
	if m.rows == nil {
		m.rows = make(map[rpcMetricKey]*rpcMetricCounters)
	}
	row := m.rows[key]
	if row == nil {
		row = &rpcMetricCounters{}
		m.rows[key] = row
	}
	row.started++
	row.active++
	m.mu.Unlock()
	var once sync.Once
	return func(err error) {
		once.Do(func() {
			code, elapsed := rpcMetricCode(err), time.Since(start).Seconds()
			m.mu.Lock()
			defer m.mu.Unlock()
			row.active--
			row.completed[code]++
			row.duration[code] += elapsed
		})
	}
}

func rpcMetricCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if s, ok := status.FromError(err); ok {
		if code := s.Code(); code <= codes.Unauthenticated {
			return code
		}
	} else if errors.Is(err, context.Canceled) {
		return codes.Canceled
	} else if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	return codes.Unknown
}

func rpcMetricType(desc *grpc.StreamDesc) string {
	if desc != nil {
		if desc.ClientStreams && desc.ServerStreams {
			return "bidi_stream"
		}
		if desc.ClientStreams {
			return "client_stream"
		}
		if desc.ServerStreams {
			return "server_stream"
		}
	}
	return "unary"
}

func rpcMetricMethod(method string) string {
	// Return a canonical constant, not an equal caller string that may retain a
	// much larger backing allocation. Unknown paths never become stored keys.
	for _, known := range [...]string{
		v0.NamedCacheService_AddIndex_FullMethodName,
		v0.NamedCacheService_Aggregate_FullMethodName,
		v0.NamedCacheService_Clear_FullMethodName,
		v0.NamedCacheService_ContainsEntry_FullMethodName,
		v0.NamedCacheService_ContainsKey_FullMethodName,
		v0.NamedCacheService_ContainsValue_FullMethodName,
		v0.NamedCacheService_Destroy_FullMethodName,
		v0.NamedCacheService_EntrySet_FullMethodName,
		v0.NamedCacheService_Events_FullMethodName,
		v0.NamedCacheService_Get_FullMethodName,
		v0.NamedCacheService_GetAll_FullMethodName,
		v0.NamedCacheService_Invoke_FullMethodName,
		v0.NamedCacheService_InvokeAll_FullMethodName,
		v0.NamedCacheService_IsEmpty_FullMethodName,
		v0.NamedCacheService_IsReady_FullMethodName,
		v0.NamedCacheService_KeySet_FullMethodName,
		v0.NamedCacheService_NextEntrySetPage_FullMethodName,
		v0.NamedCacheService_NextKeySetPage_FullMethodName,
		v0.NamedCacheService_Put_FullMethodName,
		v0.NamedCacheService_PutAll_FullMethodName,
		v0.NamedCacheService_PutIfAbsent_FullMethodName,
		v0.NamedCacheService_Remove_FullMethodName,
		v0.NamedCacheService_RemoveIndex_FullMethodName,
		v0.NamedCacheService_RemoveMapping_FullMethodName,
		v0.NamedCacheService_Replace_FullMethodName,
		v0.NamedCacheService_ReplaceMapping_FullMethodName,
		v0.NamedCacheService_Size_FullMethodName,
		v0.NamedCacheService_Truncate_FullMethodName,
		v0.NamedCacheService_Values_FullMethodName,
		v1.ProxyService_SubChannel_FullMethodName,
	} {
		if method == known {
			return known
		}
	}
	return "unknown"
}
