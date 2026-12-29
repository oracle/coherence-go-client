/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type initProxy struct {
	pb.UnimplementedProxyServiceServer
	received chan *pb.InitRequest
}

func (p *initProxy) SubChannel(stream pb.ProxyService_SubChannelServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	init := req.GetInit()
	p.received <- init
	switch init.GetScope() {
	case "unavailable":
		return status.Error(codes.Unavailable, "cannot initialize proxy")
	case "wrong-response":
		return stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Complete{Complete: &pb.Complete{}}})
	case "stall":
		<-stream.Context().Done()
		return stream.Context().Err()
	case "reject":
		return stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Error{Error: &pb.ErrorMessage{Message: "serializer rejected"}}})
	case "unsupported":
		return status.Error(codes.Unimplemented, "unsupported serializer pof")
	case "legacy":
		return status.Error(codes.Unimplemented, "Method not found: coherence.proxy.v1.ProxyService/subChannel")
	}
	if err := stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Init{Init: &pb.InitResponse{ProtocolVersion: 1, Version: "test"}}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

type legacyProxy struct {
	v0.UnimplementedNamedCacheServiceServer
	events chan *v0.MapListenerRequest
}

func (p *legacyProxy) Events(stream v0.NamedCacheService_EventsServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	p.events <- req
	if err := stream.Send(&v0.MapListenerResponse{ResponseType: &v0.MapListenerResponse_Subscribed{Subscribed: &v0.MapListenerSubscribedResponse{Uid: req.Uid}}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (*legacyProxy) Put(_ context.Context, req *v0.PutRequest) (*wrapperspb.BytesValue, error) {
	if req.Format != "pof" || req.Scope != "legacy" || !bytes.Equal(req.Key, []byte{0x15, 0x4e, 1, 'a'}) || !bytes.Equal(req.Value, []byte{0x15, 0x42, 43}) {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected put %v", req)
	}
	return wrapperspb.Bytes([]byte{0x15, 0x42, 42}), nil
}

func (*legacyProxy) Aggregate(_ context.Context, req *v0.AggregateRequest) (*wrapperspb.BytesValue, error) {
	if req.Format != "pof" || req.Scope != "legacy" ||
		!bytes.Equal(req.Aggregator, []byte{0x15, 0x1c, 0, 0x40}) ||
		!bytes.Equal(req.Filter, []byte{0x15, 0x3d, 0, 0x40}) {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected aggregate %v", req)
	}
	// Java Count returns Integer even though the client exposes int64.
	return wrapperspb.Bytes([]byte{0x15, 0x41, 7}), nil
}

func serveInitProxy(t *testing.T, address string) (string, *initProxy, *legacyProxy) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	proxy := &initProxy{received: make(chan *pb.InitRequest, 8)}
	server := grpc.NewServer()
	pb.RegisterProxyServiceServer(server, proxy)
	oldProxy := &legacyProxy{events: make(chan *v0.MapListenerRequest, 1)}
	v0.RegisterNamedCacheServiceServer(server, oldProxy)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), proxy, oldProxy
}

func TestSessionFormats(t *testing.T) {
	address, proxy, oldProxy := serveInitProxy(t, "127.0.0.1:0")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	connect := func(scope string, options ...func(*coherence.SessionOptions)) (*coherence.Session, error) {
		opts := []func(*coherence.SessionOptions){coherence.WithPlainText(), coherence.WithAddress(address), coherence.WithScope(scope)}
		return coherence.NewSession(ctx, append(opts, options...)...)
	}
	check := func(format, scope string) {
		t.Helper()
		select {
		case init := <-proxy.received:
			if init.GetFormat() != format || init.GetScope() != scope || init.GetProtocol() != "CacheService" || init.GetProtocolVersion() != 1 {
				t.Fatalf("unexpected init %v", init)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	for _, format := range []string{"json", "pof"} {
		for _, tc := range []struct {
			scope    string
			contains string
			code     codes.Code
		}{
			{"reject", "serializer rejected", codes.Unknown},
			{"unsupported", "unsupported serializer", codes.Unimplemented},
			{"unavailable", "cannot initialize proxy", codes.Unavailable},
			{"wrong-response", "InitResponse", codes.Unknown},
		} {
			s, err := connect(tc.scope, coherence.WithFormat(format))
			if err == nil || !strings.Contains(err.Error(), tc.contains) || status.Code(err) != tc.code {
				t.Fatalf("unexpected %s fallback for %s: %v, %v", format, tc.scope, s, err)
			}
			check(format, tc.scope)
		}
	}
	legacy, err := connect("legacy", coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	check("pof", "legacy")
	if legacy.GetProtocolVersion() != 0 || legacy.GetOptions().Format != "pof" {
		t.Fatalf("unexpected fallback: %v", legacy)
	}

	m, err := coherence.GetNamedMap[string, int64](legacy, "pof-legacy")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case req := <-oldProxy.events:
		if req.Format != "pof" || req.Scope != "legacy" {
			t.Fatalf("unexpected event negotiation %v", req)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if previous, err := m.Put(ctx, "a", 43); err != nil || previous == nil || *previous != 42 {
		t.Fatalf("v0 put: %v, %v", previous, err)
	}

	n, err := coherence.AggregateFilter(ctx, m, filters.Always(), aggregators.Count())
	if err != nil || n == nil || *n != 7 {
		t.Fatalf("v0 count: %v, %v", n, err)
	}

	checkUnsupportedStreams(t, ctx, m)

	jsonSession, err := connect("", coherence.WithPOFRegistry(&pof.Registry{}))
	if err != nil {
		t.Fatal(err)
	}
	defer jsonSession.Close()
	check("json", "")
	native, err := connect("", coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	check("pof", "")
	native.GetOptions().Format = "json"
	jsonSession.GetOptions().Format = "pof"
	if jsonSession.GetOptions().Format != "json" || native.GetOptions().Format != "pof" {
		t.Fatal("session formats leaked")
	}

	checkUnsupportedMessaging(t, ctx, native)
	select {
	case init := <-proxy.received:
		t.Fatalf("unsupported operation opened a new stream: %v", init)
	case req := <-oldProxy.events:
		t.Fatalf("unsupported operation opened a legacy stream: %v", req)
	default:
	}
}

func checkUnsupportedMessaging(t *testing.T, ctx context.Context, native *coherence.Session) {
	t.Helper()
	check := func(operation string, err error) {
		t.Helper()
		if !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("expected unsupported %s, got %v", operation, err)
		}
	}
	_, err := coherence.GetNamedQueue[string](ctx, native, "q", coherence.Queue)
	check("queue", err)
	_, err = coherence.GetNamedDeQueue[string](ctx, native, "dq")
	check("deque", err)
	_, err = coherence.GetNamedTopic[string](ctx, native, "t")
	check("topic", err)
	_, err = coherence.CreatePublisher[string](ctx, native, "topic")
	check("publisher", err)
	_, err = coherence.CreateSubscriber[string](ctx, native, "topic")
	check("subscriber", err)
	_, err = coherence.CreateSubscriberWithTransformer(ctx, native, "topic", extractors.Extract[string]("owner"))
	check("transformer", err)
	check("create group", coherence.CreateSubscriberGroup(ctx, native, "topic", "group"))
	check("destroy group", coherence.DestroySubscriberGroup(ctx, native, 1, "group"))
	near := coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10})
	_, err = coherence.GetNamedCache[string, string](native, "near", near)
	check("near cache", err)
	_, err = coherence.GetNamedMap[string, string](native, "near", near)
	check("near map", err)
}

// No control objects should reach the server until their POF forms are supported.
func checkUnsupportedStreams(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64]) {
	t.Helper()
	done := make(chan error, 10)
	go func() {
		unsupported := filters.LikeWithEscape(extractors.Extract[string]("owner"), "%", '🥁', false)
		keys := m.KeySetFilter(ctx, unsupported)
		done <- (<-keys).Err
		badOperands := filters.ContainsAny[any](extractors.Identity[any](), int32(0), func() {})
		done <- (<-m.KeySetFilter(ctx, filters.Not(badOperands))).Err
		badExtractor := processors.ExtractWith(extractors.Multi("owner,,balance"))
		_, invokeErr := coherence.Invoke[string, int64, []any](ctx, m, "a", badExtractor)
		done <- invokeErr
		entries := m.EntrySetFilter(ctx, filters.All(filters.Always(), unsupported))
		done <- (<-entries).Err
		values := m.ValuesFilter(ctx, unsupported)
		done <- (<-values).Err
		invokes := coherence.InvokeAll[string, int64, any](ctx, m, processors.InvokeAccessor("toString"))
		done <- (<-invokes).Err
		done <- coherence.AddIndex(ctx, m, extractors.Multi("owner,"), false)
		_, err := coherence.AggregateKeys(ctx, m, []string{"a"}, aggregators.QueryRecorder(aggregators.Explain))
		done <- err
		_, err = coherence.Invoke[string, int64, any](ctx, m, "a", processors.InvokeAccessor("toString"))
		done <- err
		done <- m.AddFilterListener(ctx, coherence.NewMapListener[string, int64](), filters.Always().AssociatedWith("a"))
	}()
	for range cap(done) {
		select {
		case err := <-done:
			if !errors.Is(err, pof.ErrUnsupported) {
				t.Fatalf("expected unsupported POF control, got %v", err)
			}
		case <-ctx.Done():
			t.Fatal("stream did not return its serialization error")
		}
	}
}

func TestConcurrentSessionFormats(t *testing.T) {
	address, proxy, _ := serveInitProxy(t, "127.0.0.1:0")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, format := range []string{"pof", "json", "pof", "json"} {
		wg.Go(func() {
			var retained *coherence.SessionOptions
			s, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress(address),
				coherence.WithScope(format), coherence.WithFormat(format), func(options *coherence.SessionOptions) { retained = options })
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			retained.Format = "changed"
			if got := s.GetOptions().Format; got != format {
				t.Errorf("expected immutable format %s, got %s", format, got)
			}
		})
	}
	wg.Wait()
	for range 4 {
		select {
		case init := <-proxy.received:
			if init.Format != init.Scope {
				t.Fatalf("format leaked across sessions: %v", init)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestInitTimeout(t *testing.T) {
	address, proxy, _ := serveInitProxy(t, "127.0.0.1:0")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress(address),
			coherence.WithScope("stall"), coherence.WithFormat("pof"))
		done <- err
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-proxy.received:
		cancel()
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled init returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("v1 init ignored session cancellation")
	}
}

func TestInitRequestDeadline(t *testing.T) {
	address, _, _ := serveInitProxy(t, "127.0.0.1:0")
	_, err := coherence.NewSession(t.Context(), coherence.WithPlainText(), coherence.WithAddress(address),
		coherence.WithScope("stall"), coherence.WithRequestTimeout(250*time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stalled handshake returned %v", err)
	}
}

func TestRejectedReconnect(t *testing.T) {
	address, server, _ := startProxy(t, "127.0.0.1:0", 1, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithScope("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	down, closed := make(chan struct{}, 1), make(chan struct{}, 1)
	s.AddSessionLifecycleListener(coherence.NewSessionLifecycleListener().
		OnDisconnected(func(coherence.SessionLifecycleEvent) { down <- struct{}{} }).
		OnReconnected(func(coherence.SessionLifecycleEvent) { t.Error("reconnected without a v1 cache service") }).
		OnClosed(func(coherence.SessionLifecycleEvent) { closed <- struct{}{} }))
	server.Stop()
	select {
	case <-down:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A legacy replacement cannot honor the existing v1 session.
	_, _, legacy := startProxy(t, address, 0, 0)
	select {
	case <-closed:
		if s.GetProtocolVersion() != 1 || !s.IsClosed() || legacy.streams.Load() != 0 {
			t.Fatalf("session downgraded on reconnect: %v", s)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestInitReadyTimeout(t *testing.T) {
	address, server, _ := startProxy(t, "127.0.0.1:0", 1, 0)
	server.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
		coherence.WithReadyTimeout(200*time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expected ready timeout before caller deadline, got %v", err)
	}
}
