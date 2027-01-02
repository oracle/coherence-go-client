/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestSessionInterceptorsConfiguration(t *testing.T) {
	// SessionOptions was comparable before interceptors were added.
	// Existing equality/map-key code must continue to compile and work.
	zero := SessionOptions{}
	unchanged := zero
	WithUnaryInterceptors()(&unchanged)
	WithStreamInterceptors()(&unchanged)
	if unchanged != zero || !map[SessionOptions]bool{zero: true}[unchanged] {
		t.Fatal("empty interceptor options changed a comparable configuration")
	}
	var unaryCalls, streamCalls int
	u := func(context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption) error {
		unaryCalls++
		return nil
	}
	s := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, grpc.Streamer, ...grpc.CallOption) (grpc.ClientStream, error) {
		streamCalls++
		return nil, nil
	}
	unary := []grpc.UnaryClientInterceptor{u}
	stream := []grpc.StreamClientInterceptor{s}
	uOption, sOption := WithUnaryInterceptors(unary...), WithStreamInterceptors(stream...)
	unary[0], stream[0] = nil, nil // Options own their input immediately.
	var captured *SessionOptions
	first, err := configuredSession(context.Background(), uOption, sOption, func(o *SessionOptions) { captured = o })
	if err != nil {
		t.Fatal(err)
	}
	captured.interceptors.unary[0], captured.interceptors.stream[0] = nil, nil
	returned := first.GetOptions()
	returned.interceptors.unary[0], returned.interceptors.stream[0] = nil, nil
	second, err := configuredSession(context.Background(), uOption, sOption, uOption, sOption)
	if err != nil {
		t.Fatal(err)
	}
	for i, session := range []*Session{first, second} {
		options := session.GetOptions()
		if len(options.interceptors.unary) != i+1 || len(options.interceptors.stream) != i+1 {
			t.Fatalf("session %d: repeated options did not append", i)
		}
		for _, hook := range options.interceptors.unary {
			if hook == nil {
				t.Fatal("unary slice escaped")
			}
			_ = hook(context.Background(), "", nil, nil, nil, nil)
		}
		for _, hook := range options.interceptors.stream {
			if hook == nil {
				t.Fatal("stream slice escaped")
			}
			_, _ = hook(context.Background(), nil, nil, "", nil)
		}
	}
	if unaryCalls != 3 || streamCalls != 3 {
		t.Fatalf("function values not retained: unary=%d stream=%d", unaryCalls, streamCalls)
	}
	directUnary, directStream := []grpc.UnaryClientInterceptor{u}, []grpc.StreamClientInterceptor{s}
	direct, err := configuredSession(context.Background(), func(o *SessionOptions) {
		o.interceptors = &sessionInterceptors{unary: directUnary, stream: directStream}
	}, WithUnaryInterceptors(), WithStreamInterceptors())
	if err != nil {
		t.Fatal(err)
	}
	directUnary[0], directStream[0] = nil, nil
	if direct.GetOptions().interceptors.unary[0] == nil || direct.GetOptions().interceptors.stream[0] == nil {
		t.Fatal("custom option slices escaped")
	}
	for _, tc := range []struct {
		name   string
		option func(*SessionOptions)
	}{
		{"unary", WithUnaryInterceptors(u, nil)},
		{"stream", WithStreamInterceptors(s, nil)},
		{"custom unary", func(o *SessionOptions) {
			o.interceptors = &sessionInterceptors{unary: []grpc.UnaryClientInterceptor{nil}}
		}},
		{"custom stream", func(o *SessionOptions) {
			o.interceptors = &sessionInterceptors{stream: []grpc.StreamClientInterceptor{nil}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewSession(context.Background(), WithTLSClientCert("/missing/interceptor-test-cert"), tc.option)
			if err == nil || !strings.Contains(err.Error(), "interceptor") || !strings.Contains(err.Error(), "must not be nil") {
				t.Fatalf("nil validation must precede credentials and dial: %v", err)
			}
		})
	}
}

type interceptorTrace struct {
	mu       sync.Mutex
	steps    []string
	streams  map[string]int
	sent     atomic.Int32
	received atomic.Int32
}

func (r *interceptorTrace) step(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.steps = append(r.steps, s)
}

func (r *interceptorTrace) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	steps := r.steps
	r.steps = nil
	return steps
}

func (r *interceptorTrace) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.streams[method]
}

func (r *interceptorTrace) unary(name string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		r.step(name + " before " + method)
		defer r.step(name + " after " + method)
		return next(metadata.AppendToOutgoingContext(ctx, "x-hook", name), method, req, reply, cc, opts...)
	}
}

func (r *interceptorTrace) stream(name string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		r.step(name + " before " + method)
		defer r.step(name + " after " + method)
		if name == "a" {
			r.mu.Lock()
			if r.streams == nil {
				r.streams = make(map[string]int)
			}
			r.streams[method]++
			r.mu.Unlock()
		}
		stream, err := next(metadata.AppendToOutgoingContext(ctx, "x-hook", name), desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		return &interceptorObservedStream{ClientStream: stream, trace: r}, nil
	}
}

type interceptorObservedStream struct {
	grpc.ClientStream
	trace *interceptorTrace
}

func (s *interceptorObservedStream) SendMsg(m any) error {
	s.trace.sent.Add(1)
	return s.ClientStream.SendMsg(m)
}

func (s *interceptorObservedStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err == nil {
		s.trace.received.Add(1)
	}
	return err
}

type interceptorObservation struct {
	method, protocol string
	version          int32
	metadata         metadata.MD
}

type interceptorPeer struct {
	v0.UnimplementedNamedCacheServiceServer
	v1.UnimplementedProxyServiceServer
	observations chan interceptorObservation
	waiting      chan string
	sizes        atomic.Int32
	cacheID      int32
}

func (p *interceptorPeer) observe(ctx context.Context, method, protocol string, version int32) {
	md, _ := metadata.FromIncomingContext(ctx)
	select {
	case p.observations <- interceptorObservation{method, protocol, version, md.Copy()}:
	case <-ctx.Done():
	}
}

func (p *interceptorPeer) wait(ctx context.Context, name string) error {
	select {
	case p.waiting <- name:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return status.FromContextError(ctx.Err()).Err()
}

func (p *interceptorPeer) Size(ctx context.Context, req *v0.SizeRequest) (*wrapperspb.Int32Value, error) {
	p.observe(ctx, "size", "", 0)
	p.sizes.Add(1)
	switch req.Cache {
	case "reject":
		return nil, status.Error(codes.PermissionDenied, "server refusal")
	case "wait":
		return nil, p.wait(ctx, "size")
	default:
		return wrapperspb.Int32(7), nil
	}
}

func (p *interceptorPeer) GetAll(req *v0.GetAllRequest, stream v0.NamedCacheService_GetAllServer) error {
	p.observe(stream.Context(), "getAll", "", 0)
	if req.Cache == "wait" {
		return p.wait(stream.Context(), "getAll")
	}
	return stream.Send(&v0.Entry{Key: []byte("\x15\"one\""), Value: []byte("\x15\"value\"")})
}

func (p *interceptorPeer) Events(stream v0.NamedCacheService_EventsServer) error {
	p.observe(stream.Context(), "events", "", 0)
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		response := &v0.MapListenerResponse{}
		if req.Type == v0.MapListenerRequest_INIT || req.Subscribe {
			response.ResponseType = &v0.MapListenerResponse_Subscribed{Subscribed: &v0.MapListenerSubscribedResponse{Uid: req.Uid}}
		} else {
			response.ResponseType = &v0.MapListenerResponse_Unsubscribed{Unsubscribed: &v0.MapListenerUnsubscribedResponse{Uid: req.Uid}}
		}
		if err := stream.Send(response); err != nil {
			return err
		}
	}
}

func (p *interceptorPeer) SubChannel(stream v1.ProxyService_SubChannelServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	init := first.GetInit()
	if init == nil {
		return status.Error(codes.InvalidArgument, "expected initialization")
	}
	p.observe(stream.Context(), "subChannel", init.Protocol, init.ProtocolVersion)
	if err := stream.Send(&v1.ProxyResponse{Id: first.Id, Response: &v1.ProxyResponse_Init{Init: &v1.InitResponse{ProtocolVersion: init.ProtocolVersion}}}); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if init.Protocol != string(cacheServiceProtocol) {
			return status.Error(codes.Unimplemented, "test peer only opens messaging streams")
		}
		op := &v1.NamedCacheRequest{}
		if err := req.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		var result *v1.NamedCacheResponse
		switch op.Type {
		case v1.NamedCacheRequestType_EnsureCache:
			result = &v1.NamedCacheResponse{CacheId: p.cacheID}
		case v1.NamedCacheRequestType_Size:
			if op.GetCacheId() != p.cacheID {
				return status.Error(codes.InvalidArgument, "stale cache id")
			}
			value, _ := anypb.New(wrapperspb.Int32(7))
			result = &v1.NamedCacheResponse{CacheId: p.cacheID, Message: value}
		case v1.NamedCacheRequestType_ContinuousAggregation, v1.NamedCacheRequestType_MapListener:
		default:
			return status.Error(codes.Unimplemented, "unexpected cache request")
		}
		if result != nil {
			value, _ := anypb.New(result)
			if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Message{Message: value}}); err != nil {
				return err
			}
		}
		if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Complete{Complete: &v1.Complete{}}}); err != nil {
			return err
		}
	}
}

func startInterceptorPeer(t *testing.T, address string, version int, cacheID int32) (string, *grpc.Server, *interceptorPeer) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	peer := &interceptorPeer{observations: make(chan interceptorObservation, 64), waiting: make(chan string, 4), cacheID: cacheID}
	server := grpc.NewServer()
	v0.RegisterNamedCacheServiceServer(server, peer)
	if version == 1 {
		v1.RegisterProxyServiceServer(server, peer)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("test gRPC server did not stop")
		}
	})
	return listener.Addr().String(), server, peer
}

func interceptorSession(t *testing.T, ctx context.Context, address string, trace *interceptorTrace, extra ...func(*SessionOptions)) *Session {
	t.Helper()
	options := []func(*SessionOptions){WithAddress(address), WithPlainText(), WithRequestTimeout(5 * time.Second), WithReadyTimeout(5 * time.Second),
		WithUnaryInterceptors(trace.unary("a")), WithUnaryInterceptors(trace.unary("b")),
		WithStreamInterceptors(trace.stream("a")), WithStreamInterceptors(trace.stream("b"))}
	session, err := NewSession(ctx, append(options, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	return session
}

func interceptorNext(t *testing.T, ctx context.Context, peer *interceptorPeer, method string) interceptorObservation {
	t.Helper()
	select {
	case observation := <-peer.observations:
		if observation.method != method || !slices.Equal(observation.metadata.Get("x-hook"), []string{"a", "b"}) {
			t.Fatalf("unexpected observation: %+v", observation)
		}
		return observation
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return interceptorObservation{}
	}
}

func interceptorOrder(t *testing.T, trace *interceptorTrace, method string) {
	t.Helper()
	want := []string{"a before " + method, "b before " + method, "b after " + method, "a after " + method}
	if got := trace.take(); !slices.Equal(got, want) {
		t.Fatalf("interceptor order: got %v want %v", got, want)
	}
}

func TestSessionInterceptorsLegacyTransport(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	address, _, peer := startInterceptorPeer(t, "127.0.0.1:0", 0, 0)
	trace := &interceptorTrace{}
	s := interceptorSession(t, ctx, address, trace)
	m, err := GetNamedMap[string, string](s, "one")
	if err != nil {
		t.Fatal(err)
	}
	interceptorNext(t, ctx, peer, "events")
	trace.take() // Includes the unavailable v1 probe and v0 listener stream.
	operation := metadata.AppendToOutgoingContext(ctx, "x-operation", "one")
	if size, err := m.Size(operation); err != nil || size != 7 {
		t.Fatalf("size: %d %v", size, err)
	}
	interceptorOrder(t, trace, v0.NamedCacheService_Size_FullMethodName)
	if got := interceptorNext(t, ctx, peer, "size").metadata.Get("x-operation"); !slices.Equal(got, []string{"one"}) {
		t.Fatalf("unary operation metadata lost: %v", got)
	}
	count := 0
	for row := range m.GetAll(operation, []string{"one"}) {
		if row.Err != nil || row.Key != "one" || row.Value != "value" {
			t.Fatalf("getAll: %+v", row)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("getAll row count: %d", count)
	}
	interceptorOrder(t, trace, v0.NamedCacheService_GetAll_FullMethodName)
	if got := interceptorNext(t, ctx, peer, "getAll").metadata.Get("x-operation"); !slices.Equal(got, []string{"one"}) {
		t.Fatalf("v0 stream operation metadata lost: %v", got)
	}
	if trace.sent.Load() == 0 || trace.received.Load() == 0 {
		t.Fatal("wrapped streams did not observe messages")
	}
	plain, err := NewSession(ctx, WithAddress(address), WithPlainText(), WithReadyTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(plain.Close)
	if _, err := v0.NewNamedCacheServiceClient(plain.conn).Size(ctx, &v0.SizeRequest{Cache: "plain"}); err != nil {
		t.Fatal(err)
	}
	select {
	case observation := <-peer.observations:
		if observation.method != "size" || len(observation.metadata.Get("x-hook")) != 0 {
			t.Fatalf("hooks leaked to another session: %+v", observation)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := trace.take(); len(got) != 0 {
		t.Fatalf("hooks ran for unconfigured session: %v", got)
	}
}

func TestSessionInterceptorsErrorsAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	address, _, peer := startInterceptorPeer(t, "127.0.0.1:0", 0, 0)
	sentinel := errors.New("application interceptor refusal")
	block := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		if len(md.Get("x-refuse")) != 0 {
			return sentinel
		}
		return next(ctx, method, req, reply, cc, opts...)
	}
	s := interceptorSession(t, ctx, address, &interceptorTrace{}, WithUnaryInterceptors(block))
	client := v0.NewNamedCacheServiceClient(s.conn)
	if _, err := client.Size(metadata.AppendToOutgoingContext(ctx, "x-refuse", "true"), &v0.SizeRequest{}); !errors.Is(err, sentinel) {
		t.Fatalf("interceptor error lost: %v", err)
	}
	if peer.sizes.Load() != 0 {
		t.Fatal("refused RPC reached server")
	}
	if _, err := client.Size(ctx, &v0.SizeRequest{Cache: "reject"}); status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "server refusal") {
		t.Fatalf("server error lost: %v", err)
	}
	interceptorNext(t, ctx, peer, "size")
	for _, name := range []string{"size", "getAll"} {
		callCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			if name == "size" {
				_, err := client.Size(callCtx, &v0.SizeRequest{Cache: "wait"})
				done <- err
			} else {
				stream, err := client.GetAll(callCtx, &v0.GetAllRequest{Cache: "wait"})
				if err == nil {
					_, err = stream.Recv()
				}
				done <- err
			}
		}()
		select {
		case got := <-peer.waiting:
			if got != name {
				t.Fatalf("expected %s dispatch, got %s", name, got)
			}
		case <-ctx.Done():
			stop()
			t.Fatal(ctx.Err())
		}
		stop()
		select {
		case err := <-done:
			if status.Code(err) != codes.Canceled {
				t.Fatalf("%s cancellation lost: %v", name, err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		interceptorNext(t, ctx, peer, name)
	}
	if peer.sizes.Load() != 2 {
		t.Fatalf("unexpected retry or replay: %d size calls", peer.sizes.Load())
	}
	refuseStream := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, grpc.Streamer, ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, status.Error(codes.PermissionDenied, "stream interceptor refusal")
	}
	_, err := NewSession(ctx, WithAddress(address), WithPlainText(), WithStreamInterceptors(refuseStream))
	if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "stream interceptor refusal") {
		t.Fatalf("stream error must not become v0 fallback: %v", err)
	}
}

func TestSessionInterceptorsV1StreamsAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	address, server, peer := startInterceptorPeer(t, "127.0.0.1:0", 1, 11)
	trace := &interceptorTrace{}
	initCtx, stopInit := context.WithCancel(metadata.AppendToOutgoingContext(ctx, "x-caller", "initialization"))
	s := interceptorSession(t, initCtx, address, trace)
	stopInit() // The established v1 stream outlives its initialization context.
	initial := interceptorNext(t, ctx, peer, "subChannel")
	if initial.protocol != string(cacheServiceProtocol) || initial.version != 1 || len(initial.metadata.Get("x-caller")) != 0 {
		t.Fatalf("unexpected cache stream context/protocol: %+v", initial)
	}
	m, err := GetNamedMap[string, string](s, "one")
	if err != nil {
		t.Fatal(err)
	}
	trace.take()
	operation := metadata.AppendToOutgoingContext(ctx, "x-operation", "one")
	for range 2 {
		if size, err := m.Size(operation); err != nil || size != 7 {
			t.Fatalf("v1 size: %d %v", size, err)
		}
	}
	if got := trace.take(); len(got) != 0 {
		t.Fatalf("v1 cache operation created a new stream or unary RPC: %v", got)
	}
	const method = v1.ProxyService_SubChannel_FullMethodName
	if trace.count(method) != 1 {
		t.Fatalf("expected one shared cache stream, got %d", trace.count(method))
	}
	continuous, err := NewContinuousAggregation(m, filters.Always(), aggregators.Count())
	if err != nil {
		t.Fatal(err)
	}
	for _, call := range []func(context.Context) error{continuous.Register, continuous.Remove} {
		if err := call(operation); err != nil {
			t.Fatal(err)
		}
		interceptorOrder(t, trace, method)
		observation := interceptorNext(t, ctx, peer, "subChannel")
		if observation.protocol != string(cacheServiceProtocol) || observation.version != 2 || len(observation.metadata.Get("x-operation")) != 0 {
			t.Fatalf("dedicated stream metadata/protocol: %+v", observation)
		}
	}
	for _, protocol := range []V1ProxyProtocol{queueServiceProtocol, topicServiceProtocol} {
		manager, err := s.openMessaging(operation, protocol)
		if err != nil {
			t.Fatal(err)
		}
		again, err := s.openMessaging(operation, protocol)
		if err != nil || manager != again {
			t.Fatalf("messaging stream reuse: %v", err)
		}
		interceptorOrder(t, trace, method)
		observation := interceptorNext(t, ctx, peer, "subChannel")
		if observation.protocol != string(protocol) || observation.version != 1 || len(observation.metadata.Get("x-operation")) != 0 {
			t.Fatalf("messaging stream metadata/protocol: %+v", observation)
		}
	}
	if trace.count(method) != 5 || trace.sent.Load() == 0 || trace.received.Load() == 0 {
		t.Fatalf("unexpected stream/message counts: %d/%d/%d", trace.count(method), trace.sent.Load(), trace.received.Load())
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
	_, _, replacement := startInterceptorPeer(t, address, 1, 22)
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if size, err := m.Size(ctx); err != nil || size != 7 {
		t.Fatalf("retained map after recovery: %d %v", size, err)
	}
	interceptorOrder(t, trace, method)
	observation := interceptorNext(t, ctx, replacement, "subChannel")
	if observation.protocol != string(cacheServiceProtocol) || observation.version != 1 || trace.count(method) != 6 {
		t.Fatalf("replacement stream: %+v count=%d", observation, trace.count(method))
	}
}

func (p *interceptorPeer) Put(ctx context.Context, req *v0.PutRequest) (*wrapperspb.BytesValue, error) {
	if req.Cache == "reject" {
		return nil, status.Error(codes.PermissionDenied, "write rejected")
	}
	return nil, p.wait(ctx, "put")
}

func (p *interceptorPeer) InvokeAll(_ *v0.InvokeAllRequest, stream v0.NamedCacheService_InvokeAllServer) error {
	return p.wait(stream.Context(), "invoke")
}

func TestLegacyMutationOutcome(t *testing.T) {
	address, _, p := startInterceptorPeer(t, "127.0.0.1:0", 0, 0)
	session := interceptorSession(t, t.Context(), address, &interceptorTrace{})
	m, err := GetNamedMap[int, string](session, "wait")
	if err != nil {
		t.Fatal(err)
	}
	reject, err := GetNamedMap[int, string](session, "reject")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reject.Put(t.Context(), 1, "x"); status.Code(err) != codes.PermissionDenied || errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	cause := errors.New("abandon RPC")
	early, stop := context.WithCancelCause(t.Context())
	stop(cause)
	if _, err = m.Put(early, 1, "x"); !errors.Is(err, cause) || errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	for _, op := range []string{"put", "invoke", "size"} {
		ctx, cancel := context.WithCancelCause(t.Context())
		done := runListenerOp(func() error {
			switch op {
			case "put":
				_, err := m.Put(ctx, 1, "x")
				return err
			case "invoke":
				return (<-InvokeAll[int, string, any](ctx, m, processors.Touch())).Err
			default:
				_, err := m.Size(ctx)
				return err
			}
		})
		if got := receiveListener(t, p.waiting); got != op {
			cancel(nil)
			t.Fatal(got)
		}
		cancel(cause)
		err := receiveListener(t, done)
		if status.Code(err) != codes.Canceled || errors.Is(err, ErrUncertainMutation) != (op != "size") || !errors.Is(err, cause) {
			t.Fatalf("%s: %v", op, err)
		}
	}
}
