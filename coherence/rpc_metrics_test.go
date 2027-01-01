/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func rpcMetricRow(t *testing.T, m *RPCMetrics, method, typ string) RPCMetric {
	t.Helper()
	for _, row := range m.Snapshot() {
		if row.Method == method && row.Type == typ {
			return row
		}
	}
	t.Fatalf("missing %s/%s metric", method, typ)
	return RPCMetric{}
}

func rpcMetricCompleted(row RPCMetric) uint64 {
	var count uint64
	for _, outcome := range row.Outcomes {
		count += outcome.Completed
	}
	return count
}

func rpcMetricExpect(t *testing.T, row RPCMetric, started, active uint64, counts map[codes.Code]uint64) {
	t.Helper()
	if row.Started != started || row.Active != active || row.Started != row.Active+rpcMetricCompleted(row) {
		t.Fatalf("incoherent counters: %+v", row)
	}
	got := make(map[codes.Code]uint64)
	for _, outcome := range row.Outcomes {
		got[outcome.Code] = outcome.Completed
		if outcome.DurationSeconds <= 0 || math.IsNaN(outcome.DurationSeconds) || math.IsInf(outcome.DurationSeconds, 0) {
			t.Fatalf("invalid duration: %+v", outcome)
		}
	}
	if !reflect.DeepEqual(got, counts) {
		t.Fatalf("completion counts %v, want %v", got, counts)
	}
}

func TestRPCMetricsUnaryPreservesCall(t *testing.T) {
	m := NewRPCMetrics()
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "not-a-label"))
	req, reply, conn := new(int), new(int), &grpc.ClientConn{}
	opts := []grpc.CallOption{grpc.WaitForReady(true)}
	sentinel := errors.New("application error with private data")
	next := func(got context.Context, method string, request, response any, cc *grpc.ClientConn, options ...grpc.CallOption) error {
		if got != ctx || method != v0.NamedCacheService_Size_FullMethodName || request != req || response != reply || cc != conn || !reflect.DeepEqual(options, opts) {
			t.Fatal("unary invocation changed")
		}
		rpcMetricExpect(t, rpcMetricRow(t, m, method, "unary"), 1, 1, map[codes.Code]uint64{})
		*response.(*int) = 7
		return sentinel
	}
	err := m.UnaryClientInterceptor()(ctx, v0.NamedCacheService_Size_FullMethodName, req, reply, conn, next, opts...)
	if err != sentinel || *reply != 7 {
		t.Fatalf("result changed: %v, %d", err, *reply)
	}
	rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_Size_FullMethodName, "unary"), 1, 0, map[codes.Code]uint64{codes.Unknown: 1})
	if len(new(RPCMetrics).Snapshot()) != 0 {
		t.Fatal("unused collector has metrics")
	}
}

// A metrics interceptor must return this exact stream without calling any
// methods. These methods emulate transport observations, not completion hooks.
type rpcMetricsOpaqueStream struct {
	grpc.ClientStream
	closed atomic.Int32
}

func (*rpcMetricsOpaqueStream) Context() context.Context { panic("metrics called stream.Context") }
func (*rpcMetricsOpaqueStream) SendMsg(any) error        { return io.EOF }
func (*rpcMetricsOpaqueStream) RecvMsg(any) error {
	return status.Error(codes.PermissionDenied, "authoritative receive status")
}
func (s *rpcMetricsOpaqueStream) CloseSend() error { s.closed.Add(1); return nil }

func TestRPCMetricsStreamCallbacksAndOwnership(t *testing.T) {
	m := NewRPCMetrics()
	ctx := context.Background()
	desc, conn := &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, &grpc.ClientConn{}
	stream := &rpcMetricsOpaqueStream{}
	var applicationCalls int
	var finish func(error)
	options := make([]grpc.CallOption, 2, 4)
	options[0] = grpc.WaitForReady(true)
	options[1] = grpc.OnFinish(func(err error) {
		applicationCalls++
		if status.Code(err) != codes.PermissionDenied {
			t.Error("application callback status changed")
		}
	})
	backing := options[:cap(options)]
	backing[2], backing[3] = grpc.MaxCallRecvMsgSize(123), grpc.MaxCallSendMsgSize(456)
	before := append([]grpc.CallOption(nil), backing...)
	streamer := func(got context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if got != ctx || d != desc || cc != conn || method != v1.ProxyService_SubChannel_FullMethodName || len(opts) != 3 || !reflect.DeepEqual(opts[0], options[0]) {
			t.Fatal("stream invocation changed")
		}
		if reflect.ValueOf(opts[1].(grpc.OnFinishCallOption).OnFinish).Pointer() != reflect.ValueOf(options[1].(grpc.OnFinishCallOption).OnFinish).Pointer() {
			t.Fatal("application callback replaced")
		}
		finish = opts[2].(grpc.OnFinishCallOption).OnFinish
		return stream, nil
	}
	got, err := m.StreamClientInterceptor()(ctx, desc, conn, v1.ProxyService_SubChannel_FullMethodName, streamer, options...)
	if err != nil || got != stream {
		t.Fatalf("stream replaced: %v", err)
	}
	if !reflect.DeepEqual(backing[:1], before[:1]) || !reflect.DeepEqual(backing[2:], before[2:]) {
		t.Fatal("caller option backing array changed")
	}
	if err := got.CloseSend(); err != nil || stream.closed.Load() != 1 {
		t.Fatal("half-close changed")
	}
	if err := got.SendMsg(nil); err != io.EOF {
		t.Fatal("send EOF changed")
	}
	terminal := got.RecvMsg(nil)
	rpcMetricExpect(t, rpcMetricRow(t, m, v1.ProxyService_SubChannel_FullMethodName, "bidi_stream"), 1, 1, map[codes.Code]uint64{})
	options[1].(grpc.OnFinishCallOption).OnFinish(terminal)
	finish(terminal)
	complete := m.Snapshot()
	finish(context.Canceled) // A late callback must not overwrite terminal status/duration.
	if applicationCalls != 1 || !reflect.DeepEqual(complete, m.Snapshot()) {
		t.Fatal("completion was duplicated")
	}
	rpcMetricExpect(t, complete[0], 1, 0, map[codes.Code]uint64{codes.PermissionDenied: 1})
	complete[0].Method, complete[0].Outcomes[0].Completed = "mutated", 999
	rpcMetricExpect(t, rpcMetricRow(t, m, v1.ProxyService_SubChannel_FullMethodName, "bidi_stream"), 1, 0, map[codes.Code]uint64{codes.PermissionDenied: 1})
}

func TestRPCMetricsCreationFailureOnce(t *testing.T) {
	for _, nativeCallback := range []bool{false, true} {
		t.Run(fmt.Sprint(nativeCallback), func(t *testing.T) {
			m := NewRPCMetrics()
			failure := status.Error(codes.Aborted, "creation failed")
			var finish func(error)
			next := func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				finish = opts[0].(grpc.OnFinishCallOption).OnFinish
				if nativeCallback {
					finish(failure)
				}
				return nil, failure
			}
			got, err := m.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{ServerStreams: true}, nil, v0.NamedCacheService_GetAll_FullMethodName, next)
			if got != nil || err != failure {
				t.Fatal("creation error changed")
			}
			finish(context.Canceled)
			rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_GetAll_FullMethodName, "server_stream"), 1, 0, map[codes.Code]uint64{codes.Aborted: 1})
		})
	}
}

func TestRPCMetricsBoundedLabelsAndCodes(t *testing.T) {
	m := NewRPCMetrics()
	hook := m.UnaryClientInterceptor()
	invoke := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return nil
	}
	for _, method := range v0.NamedCacheService_ServiceDesc.Methods {
		name := "/" + v0.NamedCacheService_ServiceDesc.ServiceName + "/" + method.MethodName
		_ = hook(context.Background(), name, nil, nil, nil, invoke)
		if rpcMetricRow(t, m, name, "unary").Started != 1 {
			t.Fatal("known unary method missing")
		}
	}
	for _, method := range v0.NamedCacheService_ServiceDesc.Streams {
		name := "/" + v0.NamedCacheService_ServiceDesc.ServiceName + "/" + method.StreamName
		_ = hook(context.Background(), name, nil, nil, nil, invoke)
		if rpcMetricRow(t, m, name, "unary").Started != 1 {
			t.Fatal("known streaming method missing")
		}
	}
	_ = hook(context.Background(), v1.ProxyService_SubChannel_FullMethodName, nil, nil, nil, invoke)
	for i := range 1000 {
		_ = hook(context.Background(), fmt.Sprintf("/application/private-%d", i), nil, nil, nil, invoke)
	}
	for _, desc := range []*grpc.StreamDesc{{ClientStreams: true}, {ServerStreams: true}, {ClientStreams: true, ServerStreams: true}} {
		_, _ = m.StreamClientInterceptor()(context.Background(), desc, nil, "/not-recorded", func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			opts[0].(grpc.OnFinishCallOption).OnFinish(nil)
			return &rpcMetricsOpaqueStream{}, nil
		})
	}
	if len(m.Snapshot()) != 34 {
		t.Fatalf("method cardinality: %d", len(m.Snapshot()))
	}
	rpcMetricExpect(t, rpcMetricRow(t, m, "unknown", "unary"), 1000, 0, map[codes.Code]uint64{codes.OK: 1000})
	for _, typ := range []string{"client_stream", "server_stream", "bidi_stream"} {
		rpcMetricExpect(t, rpcMetricRow(t, m, "unknown", typ), 1, 0, map[codes.Code]uint64{codes.OK: 1})
	}
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK}, {errors.New("private text"), codes.Unknown},
		{fmt.Errorf("wrapped: %w", context.Canceled), codes.Canceled},
		{fmt.Errorf("wrapped: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
		{status.Error(codes.Code(999), "invalid status"), codes.Unknown},
	} {
		if got := rpcMetricCode(tc.err); got != tc.code {
			t.Fatalf("code %v want %v", got, tc.code)
		}
	}
	for code := codes.OK; code <= codes.Unauthenticated; code++ {
		if got := rpcMetricCode(status.Error(code, "private text")); got != code {
			t.Fatalf("code %v want %v", got, code)
		}
	}
}

func TestRPCMetricsConcurrentCompletionAndSnapshots(t *testing.T) {
	m := NewRPCMetrics()
	var workers sync.WaitGroup
	done := make(chan struct{})
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			for _, row := range m.Snapshot() {
				if row.Started != row.Active+rpcMetricCompleted(row) {
					t.Error("incoherent concurrent snapshot")
					return
				}
			}
		}
	}()
	var calls sync.WaitGroup
	for range 32 {
		calls.Add(1)
		go func() {
			defer calls.Done()
			for range 32 {
				_, _ = m.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{ClientStreams: true}, nil, "/unknown", func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
					finish := opts[0].(grpc.OnFinishCallOption).OnFinish
					var endings sync.WaitGroup
					endings.Add(2)
					go func() { defer endings.Done(); finish(context.Canceled) }()
					go func() { defer endings.Done(); finish(context.Canceled) }()
					endings.Wait()
					return nil, context.Canceled
				})
			}
		}()
	}
	calls.Wait()
	close(done)
	workers.Wait()
	rpcMetricExpect(t, rpcMetricRow(t, m, "unknown", "client_stream"), 1024, 0, map[codes.Code]uint64{codes.Canceled: 1024})
}
