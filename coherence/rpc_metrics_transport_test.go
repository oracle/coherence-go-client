/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type rpcMetricsPeer struct {
	v0.UnimplementedNamedCacheServiceServer
	v1.UnimplementedProxyServiceServer
	entered       chan string
	release       chan struct{}
	headers       chan metadata.MD
	retries       atomic.Int32
	sizes         atomic.Int32
	cacheID       int32
	failFirstSize bool
}

func (p *rpcMetricsPeer) signal(ctx context.Context, name string) {
	select {
	case p.entered <- name:
	case <-ctx.Done():
	}
}

func (p *rpcMetricsPeer) Size(ctx context.Context, req *v0.SizeRequest) (*wrapperspb.Int32Value, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	select {
	case p.headers <- md.Copy():
	case <-ctx.Done():
	}
	switch req.Cache {
	case "error":
		return nil, status.Error(codes.PermissionDenied, "server refusal")
	case "retry":
		if p.retries.Add(1) == 1 {
			return nil, status.Error(codes.Unavailable, "first attempt")
		}
	case "wait":
		p.signal(ctx, "unary")
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return wrapperspb.Int32(7), nil
}

func (p *rpcMetricsPeer) GetAll(req *v0.GetAllRequest, stream v0.NamedCacheService_GetAllServer) error {
	if err := stream.Send(&v0.Entry{Key: []byte{1}, Value: []byte{2}}); err != nil {
		return err
	}
	if req.Cache == "error" {
		return status.Error(codes.PermissionDenied, "stream refusal after row")
	}
	return stream.Send(&v0.Entry{Key: []byte{3}, Value: []byte{4}})
}

func (p *rpcMetricsPeer) Events(stream v0.NamedCacheService_EventsServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.Uid == "half" {
		if _, err := stream.Recv(); err != io.EOF {
			return status.Error(codes.InvalidArgument, "expected half-close")
		}
		p.signal(stream.Context(), "half-close")
		select {
		case <-p.release:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		return stream.Send(&v0.MapListenerResponse{ResponseType: &v0.MapListenerResponse_Subscribed{Subscribed: &v0.MapListenerSubscribedResponse{Uid: "after-half-close"}}})
	}
	p.signal(stream.Context(), "waiting")
	<-stream.Context().Done()
	return status.FromContextError(stream.Context().Err()).Err()
}

func (p *rpcMetricsPeer) SubChannel(stream v1.ProxyService_SubChannelServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	init := req.GetInit()
	if init == nil {
		return status.Error(codes.InvalidArgument, "expected Init")
	}
	if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Init{Init: &v1.InitResponse{ProtocolVersion: init.ProtocolVersion}}}); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		op := &v1.NamedCacheRequest{}
		if err := req.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		result := &v1.NamedCacheResponse{CacheId: p.cacheID}
		switch op.Type {
		case v1.NamedCacheRequestType_EnsureCache:
		case v1.NamedCacheRequestType_Size:
			if op.GetCacheId() != p.cacheID {
				return status.Error(codes.InvalidArgument, "stale cache id")
			}
			if p.sizes.Add(1) == 1 && p.failFirstSize {
				if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Error{Error: &v1.ErrorMessage{Message: "expected operation refusal"}}}); err != nil {
					return err
				}
				continue // A request Error is terminal for that request, not the RPC.
			}
			result.Message, _ = anypb.New(wrapperspb.Int32(7))
		default:
			return status.Error(codes.Unimplemented, "unexpected request")
		}
		value, _ := anypb.New(result)
		if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Message{Message: value}}); err != nil {
			return err
		}
		if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Complete{Complete: &v1.Complete{}}}); err != nil {
			return err
		}
	}
}

func startRPCMetricsPeer(t *testing.T, address string, cacheID int32) (string, *grpc.Server, *rpcMetricsPeer) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	p := &rpcMetricsPeer{entered: make(chan string, 8), release: make(chan struct{}), headers: make(chan metadata.MD, 16), cacheID: cacheID, failFirstSize: cacheID == 11}
	s := grpc.NewServer()
	v0.RegisterNamedCacheServiceServer(s, p)
	if cacheID != 0 {
		v1.RegisterProxyServiceServer(s, p)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(listener) }()
	t.Cleanup(func() {
		s.Stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("RPC metrics peer did not stop")
		}
	})
	return listener.Addr().String(), s, p
}

func rpcMetricsConn(t *testing.T, address string, m *RPCMetrics, options ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithChainUnaryInterceptor(m.UnaryClientInterceptor()), grpc.WithChainStreamInterceptor(m.StreamClientInterceptor())}
	conn, err := grpc.NewClient(address, append(opts, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func rpcMetricAwait(t *testing.T, ctx context.Context, m *RPCMetrics, method, typ string, started, active uint64) RPCMetric {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		for _, row := range m.Snapshot() {
			if row.Method == method && row.Type == typ && row.Started == started && row.Active == active {
				return row
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s/%s %d/%d: %+v", method, typ, started, active, m.Snapshot())
			return RPCMetric{}
		case <-tick.C:
		}
	}
}

func rpcMetricsEntered(t *testing.T, ctx context.Context, p *rpcMetricsPeer, name string) {
	t.Helper()
	select {
	case got := <-p.entered:
		if got != name {
			t.Fatalf("server entered %s, expected %s", got, name)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestRPCMetricsLocalUnaryAndRetries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	address, _, peer := startRPCMetricsPeer(t, "127.0.0.1:0", 0)
	m := NewRPCMetrics()
	// Retry policy belongs to this test's gRPC connection, not the collector.
	policy := `{"methodConfig":[{"name":[{"service":"coherence.NamedCacheService","method":"size"}],"retryPolicy":{"MaxAttempts":2,"InitialBackoff":"0.001s","MaxBackoff":"0.001s","BackoffMultiplier":1,"RetryableStatusCodes":["UNAVAILABLE"]}}]}`
	conn := rpcMetricsConn(t, address, m, grpc.WithDefaultServiceConfig(policy))
	client := v0.NewNamedCacheServiceClient(conn)
	var callbacks atomic.Int32
	mdCtx := metadata.AppendToOutgoingContext(ctx, "x-application", "private-value")
	if value, err := client.Size(mdCtx, &v0.SizeRequest{}, grpc.OnFinish(func(error) { callbacks.Add(1) })); err != nil || value.Value != 7 {
		t.Fatalf("size: %v %v", value, err)
	}
	select {
	case headers := <-peer.headers:
		if headers.Get("x-application")[0] != "private-value" {
			t.Fatal("metadata changed")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := client.Size(ctx, &v0.SizeRequest{Cache: "error"}); status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
	if value, err := client.Size(ctx, &v0.SizeRequest{Cache: "retry"}); err != nil || value.Value != 7 {
		t.Fatalf("retried size: %v %v", value, err)
	}
	if peer.retries.Load() != 2 || callbacks.Load() != 1 {
		t.Fatalf("attempt/callback counts: %d/%d", peer.retries.Load(), callbacks.Load())
	}
	rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_Size_FullMethodName, "unary"), 3, 0, map[codes.Code]uint64{codes.OK: 2, codes.PermissionDenied: 1})
	callCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { _, err := client.Size(callCtx, &v0.SizeRequest{Cache: "wait"}); done <- err }()
	rpcMetricsEntered(t, ctx, peer, "unary")
	stop()
	select {
	case err := <-done:
		if status.Code(err) != codes.Canceled {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_Size_FullMethodName, "unary"), 4, 0, map[codes.Code]uint64{codes.OK: 2, codes.PermissionDenied: 1, codes.Canceled: 1})
}

func TestRPCMetricsLocalNegotiationProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address, _, _ := startRPCMetricsPeer(t, "127.0.0.1:0", 0)
	m := NewRPCMetrics()
	s, err := NewSession(ctx, WithAddress(address), WithPlainText(), WithReadyTimeout(5*time.Second),
		WithUnaryInterceptors(m.UnaryClientInterceptor()), WithStreamInterceptors(m.StreamClientInterceptor()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if s.GetProtocolVersion() != 0 {
		t.Fatal("probe changed legacy negotiation")
	}
	row := rpcMetricAwait(t, ctx, m, v1.ProxyService_SubChannel_FullMethodName, "bidi_stream", 1, 0)
	rpcMetricExpect(t, row, 1, 0, map[codes.Code]uint64{codes.Unimplemented: 1})
}

func TestRPCMetricsLocalServerStreamCompletion(t *testing.T) {
	for _, name := range []string{"success", "error"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			address, _, _ := startRPCMetricsPeer(t, "127.0.0.1:0", 0)
			m := NewRPCMetrics()
			client := v0.NewNamedCacheServiceClient(rpcMetricsConn(t, address, m))
			stream, err := client.GetAll(ctx, &v0.GetAllRequest{Cache: name})
			if err != nil {
				t.Fatal(err)
			}
			if row, err := stream.Recv(); err != nil || string(row.Key) != "\x01" {
				t.Fatalf("first row: %v %v", row, err)
			}
			rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_GetAll_FullMethodName, "server_stream"), 1, 1, map[codes.Code]uint64{})
			code := codes.PermissionDenied
			if name == "success" {
				if row, err := stream.Recv(); err != nil || string(row.Key) != "\x03" {
					t.Fatalf("second row: %v %v", row, err)
				}
				code = codes.OK
			}
			_, err = stream.Recv()
			if (code == codes.OK && err != io.EOF) || (code != codes.OK && status.Code(err) != code) {
				t.Fatalf("terminal: %v", err)
			}
			row := rpcMetricAwait(t, ctx, m, v0.NamedCacheService_GetAll_FullMethodName, "server_stream", 1, 0)
			rpcMetricExpect(t, row, 1, 0, map[codes.Code]uint64{code: 1})
			_, _ = stream.Recv()
			_, _ = stream.Recv()
			rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_GetAll_FullMethodName, "server_stream"), 1, 0, map[codes.Code]uint64{code: 1})
		})
	}
}

func TestRPCMetricsLocalHalfClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address, _, peer := startRPCMetricsPeer(t, "127.0.0.1:0", 0)
	m := NewRPCMetrics()
	stream, err := v0.NewNamedCacheServiceClient(rpcMetricsConn(t, address, m)).Events(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&v0.MapListenerRequest{Uid: "half"}); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	rpcMetricsEntered(t, ctx, peer, "half-close")
	rpcMetricExpect(t, rpcMetricRow(t, m, v0.NamedCacheService_Events_FullMethodName, "bidi_stream"), 1, 1, map[codes.Code]uint64{})
	close(peer.release)
	if reply, err := stream.Recv(); err != nil || reply.GetSubscribed().GetUid() != "after-half-close" {
		t.Fatalf("reply after half-close: %v %v", reply, err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("terminal: %v", err)
	}
	rpcMetricExpect(t, rpcMetricAwait(t, ctx, m, v0.NamedCacheService_Events_FullMethodName, "bidi_stream", 1, 0), 1, 0, map[codes.Code]uint64{codes.OK: 1})
}

func TestRPCMetricsLocalCancelAndFailure(t *testing.T) {
	for _, name := range []string{"cancel-no-recv", "cancel-recv", "deadline-no-recv", "connection-close", "creation-error", "send-error"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			address, _, peer := startRPCMetricsPeer(t, "127.0.0.1:0", 0)
			m := NewRPCMetrics()
			conn := rpcMetricsConn(t, address, m)
			callCtx, stop := context.WithCancel(ctx)
			defer stop()
			if name == "deadline-no-recv" {
				var stopDeadline context.CancelFunc
				callCtx, stopDeadline = context.WithTimeout(callCtx, time.Second)
				defer stopDeadline()
			}
			if name == "creation-error" {
				stop()
			}
			var callbacks atomic.Int32
			observed := make(chan codes.Code, 2)
			opts := []grpc.CallOption{grpc.OnFinish(func(err error) { callbacks.Add(1); observed <- status.Code(err) })}
			if name == "send-error" {
				opts = append(opts, grpc.MaxCallSendMsgSize(4))
			}
			stream, err := v0.NewNamedCacheServiceClient(conn).Events(callCtx, opts...)
			want := codes.Canceled
			switch name {
			case "creation-error":
				if status.Code(err) != codes.Canceled {
					t.Fatalf("pre-canceled creation: %v", err)
				}
			case "send-error":
				if err != nil {
					t.Fatal(err)
				}
				if err := stream.Send(&v0.MapListenerRequest{Uid: strings.Repeat("x", 128)}); status.Code(err) != codes.ResourceExhausted {
					t.Fatalf("local send failure: %v", err)
				}
				want = codes.ResourceExhausted
			default:
				if err != nil {
					t.Fatal(err)
				}
				if err := stream.Send(&v0.MapListenerRequest{Uid: "wait"}); err != nil {
					t.Fatal(err)
				}
				rpcMetricsEntered(t, ctx, peer, "waiting")
				switch name {
				case "cancel-no-recv":
					stop()
				case "cancel-recv":
					started, done := make(chan struct{}), make(chan error, 1)
					go func() { close(started); _, err := stream.Recv(); done <- err }()
					<-started
					stop()
					select {
					case err := <-done:
						if status.Code(err) != codes.Canceled {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				case "connection-close":
					_ = conn.Close()
				case "deadline-no-recv":
					want = codes.DeadlineExceeded
				}
			}
			select {
			case code := <-observed:
				if code != want {
					t.Fatalf("native callback %s want %s", code, want)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			row := rpcMetricAwait(t, ctx, m, v0.NamedCacheService_Events_FullMethodName, "bidi_stream", 1, 0)
			rpcMetricExpect(t, row, 1, 0, map[codes.Code]uint64{want: 1})
			if callbacks.Load() != 1 {
				t.Fatalf("application callback count: %d", callbacks.Load())
			}
		})
	}
}

func TestRPCMetricsLocalV1EnvelopesAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	address, server, _ := startRPCMetricsPeer(t, "127.0.0.1:0", 11)
	m := NewRPCMetrics()
	finished := make(chan codes.Code, 4)
	observeNative := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		owned := append([]grpc.CallOption(nil), opts...)
		owned = append(owned, grpc.OnFinish(func(err error) { finished <- status.Code(err) }))
		return next(ctx, desc, cc, method, owned...)
	}
	s, err := NewSession(ctx, WithAddress(address), WithPlainText(), WithReadyTimeout(5*time.Second), WithRequestTimeout(5*time.Second), WithUnaryInterceptors(m.UnaryClientInterceptor()), WithStreamInterceptors(m.StreamClientInterceptor(), observeNative))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	cache, err := GetNamedMap[string, string](s, "metrics")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Size(ctx); err == nil || !strings.Contains(err.Error(), "expected operation refusal") {
		t.Fatalf("request error envelope: %v", err)
	}
	if size, err := cache.Size(ctx); err != nil || size != 7 {
		t.Fatalf("subsequent request: %d %v", size, err)
	}
	const method = v1.ProxyService_SubChannel_FullMethodName
	rpcMetricExpect(t, rpcMetricRow(t, m, method, "bidi_stream"), 1, 1, map[codes.Code]uint64{})
	if len(m.Snapshot()) != 1 {
		t.Fatal("v1 operation was counted as unary RPC")
	}
	disconnected, reconnected := make(chan struct{}, 1), make(chan struct{}, 1)
	s.AddSessionLifecycleListener(NewSessionLifecycleListener().OnDisconnected(func(SessionLifecycleEvent) {
		select {
		case disconnected <- struct{}{}:
		default:
		}
	}).OnReconnected(func(SessionLifecycleEvent) {
		select {
		case reconnected <- struct{}{}:
		default:
		}
	}))
	server.Stop()
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var oldCode codes.Code
	select {
	case oldCode = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if oldCode != codes.Unavailable && oldCode != codes.Canceled {
		t.Fatalf("unexpected native loss status: %v", oldCode)
	}
	rpcMetricExpect(t, rpcMetricAwait(t, ctx, m, method, "bidi_stream", 1, 0), 1, 0, map[codes.Code]uint64{oldCode: 1})
	_, _, _ = startRPCMetricsPeer(t, address, 22)
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if size, err := cache.Size(ctx); err != nil || size != 7 {
		t.Fatalf("recovered request: %d %v", size, err)
	}
	rpcMetricExpect(t, rpcMetricRow(t, m, method, "bidi_stream"), 2, 1, map[codes.Code]uint64{oldCode: 1})
	s.Close()
	var closeCode codes.Code
	select {
	case closeCode = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	counts := map[codes.Code]uint64{oldCode: 1}
	counts[closeCode]++
	rpcMetricExpect(t, rpcMetricAwait(t, ctx, m, method, "bidi_stream", 2, 0), 2, 0, counts)
}
