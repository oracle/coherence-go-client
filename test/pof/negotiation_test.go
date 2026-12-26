/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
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
	case "reject":
		return stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Error{Error: &pb.ErrorMessage{Message: "serializer rejected"}}})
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

func TestSessionFormats(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &initProxy{received: make(chan *pb.InitRequest, 1)}
	server := grpc.NewServer()
	pb.RegisterProxyServiceServer(server, proxy)
	oldProxy := &legacyProxy{events: make(chan *v0.MapListenerRequest, 1)}
	v0.RegisterNamedCacheServiceServer(server, oldProxy)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	connect := func(scope string, options ...func(*coherence.SessionOptions)) (*coherence.Session, error) {
		opts := []func(*coherence.SessionOptions){coherence.WithPlainText(), coherence.WithAddress(listener.Addr().String()), coherence.WithScope(scope)}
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

	if _, err = connect("reject", coherence.WithFormat("pof")); err == nil || !strings.Contains(err.Error(), "serializer rejected") {
		t.Fatalf("expected rejection to reach caller, got %v", err)
	}
	check("pof", "reject")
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
	if jsonSession.GetOptions().Format != "json" || native.GetOptions().Format != "pof" {
		t.Fatal("session formats leaked")
	}

	if _, err = coherence.GetNamedQueue[string](ctx, native, "q", coherence.Queue); err == nil {
		t.Fatal("POF queue enabled")
	}
	if _, err = coherence.GetNamedDeQueue[string](ctx, native, "dq"); err == nil {
		t.Fatal("POF deque enabled")
	}
	if _, err = coherence.GetNamedTopic[string](ctx, native, "t"); err == nil {
		t.Fatal("POF topic enabled")
	}
}
