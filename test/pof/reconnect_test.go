/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
)

// Restart a real transport and change cache IDs after each restart.
// Each scope expects a specific format, independent of what the client sends.
type restartProxy struct {
	v0.UnimplementedNamedCacheServiceServer
	v1.UnimplementedProxyServiceServer
	baseID     int32
	streams    atomic.Int32
	pages      atomic.Int32
	queries    chan scriptedQuery
	invokes    chan scriptedInvoke
	controls   chan []byte
	aggregates chan []byte
}

func updateFor(scope string) *v1.MapEventMessage {
	if scope == "pof" {
		return &v1.MapEventMessage{Id: 2, Key: []byte{0x15, 0x4e, 1, 'a'},
			OldValue: []byte{0x15, 0x42, 42}, NewValue: []byte{0x15, 0x42, 43}}
	}
	return &v1.MapEventMessage{Id: 2, Key: []byte("\x15\"a\""),
		OldValue: []byte("\x1542"), NewValue: []byte("\x1543")}
}

func (p *restartProxy) Events(stream v0.NamedCacheService_EventsServer) error {
	p.streams.Add(1)
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if req.Format != req.Scope {
			return fmt.Errorf("unexpected v0 format %q for scope %q", req.Format, req.Scope)
		}
		if req.Type == v0.MapListenerRequest_INIT {
			if err = stream.Send(&v0.MapListenerResponse{ResponseType: &v0.MapListenerResponse_Subscribed{Subscribed: &v0.MapListenerSubscribedResponse{Uid: req.Uid}}}); err != nil {
				return err
			}
			continue
		}
		event := updateFor(req.Scope)
		if !bytes.Equal(event.Key, req.Key) {
			return fmt.Errorf("wrong v0 key %x", req.Key)
		}
		ack := &v0.MapListenerSubscribedResponse{Uid: req.Uid}
		if err = stream.Send(&v0.MapListenerResponse{ResponseType: &v0.MapListenerResponse_Subscribed{Subscribed: ack}}); err != nil {
			return err
		}
		update := &v0.MapEventResponse{Id: event.Id, Key: event.Key, OldValue: event.OldValue, NewValue: event.NewValue}
		if err = stream.Send(&v0.MapListenerResponse{ResponseType: &v0.MapListenerResponse_Event{Event: update}}); err != nil {
			return err
		}
	}
}

func sendCacheResponse(stream v1.ProxyService_SubChannelServer, id int64, reply *v1.NamedCacheResponse) error {
	data, err := anypb.New(reply)
	if err != nil {
		return err
	}
	return stream.Send(&v1.ProxyResponse{Id: id, Response: &v1.ProxyResponse_Message{Message: data}})
}

func (p *restartProxy) SubChannel(stream v1.ProxyService_SubChannelServer) error {
	p.streams.Add(1)
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	init := req.GetInit()
	if init == nil || init.Format != init.Scope || init.Protocol != "CacheService" {
		return fmt.Errorf("unexpected init %v", init)
	}
	if err = stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Init{Init: &v1.InitResponse{ProtocolVersion: 1}}}); err != nil {
		return err
	}
	nextID := p.baseID
	for {
		req, err = stream.Recv()
		if err != nil {
			return err
		}
		op := &v1.NamedCacheRequest{}
		if err = req.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		switch op.Type {
		case v1.NamedCacheRequestType_EnsureCache:
			nextID++
			err = sendCacheResponse(stream, req.Id, &v1.NamedCacheResponse{CacheId: nextID})
		case v1.NamedCacheRequestType_MapListener:
			err = p.sendUpdate(stream, init.Scope, op)
		case v1.NamedCacheRequestType_Aggregate:
			err = p.aggregateV1(stream, req.Id, op)
		case v1.NamedCacheRequestType_Invoke:
			if err = p.invokeV1(stream, req.Id, init.Scope, op); err != nil {
				return err
			}
			continue
		case v1.NamedCacheRequestType_Index:
			var index v1.IndexRequest
			if err = op.Message.UnmarshalTo(&index); err == nil {
				err = p.indexControl(index.Extractor, index.Comparator, index.GetSorted())
			}
		case v1.NamedCacheRequestType_QueryEntries, v1.NamedCacheRequestType_QueryKeys, v1.NamedCacheRequestType_QueryValues:
			err = p.queryV1(stream, req.Id, op)
			if err == errRejectedQuery {
				failure := &v1.ErrorMessage{Message: err.Error()}
				if err = stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Error{Error: failure}}); err != nil {
					return err
				}
				continue
			}
		case v1.NamedCacheRequestType_PageOfEntries:
			err = p.sendPage(stream, req.Id, op)
		case v1.NamedCacheRequestType_PageOfKeys:
			failure := &v1.ErrorMessage{Message: "page rejected"}
			if err = stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Error{Error: failure}}); err != nil {
				return err
			}
			continue
		default:
			return fmt.Errorf("unexpected operation %v", op.Type)
		}
		if err != nil {
			return err
		}
		if err = stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Complete{Complete: &v1.Complete{}}}); err != nil {
			return err
		}
	}
}

func (p *restartProxy) sendUpdate(stream v1.ProxyService_SubChannelServer, scope string, op *v1.NamedCacheRequest) error {
	listener := &v1.MapListenerRequest{}
	if err := op.Message.UnmarshalTo(listener); err != nil {
		return err
	}
	event := updateFor(scope)
	if op.GetCacheId() <= p.baseID || !bytes.Equal(listener.GetKeyOrFilter().GetKey(), event.Key) {
		return fmt.Errorf("stale ID or wrong v1 key: %v", op)
	}
	msg, err := anypb.New(event)
	if err != nil {
		return err
	}
	return sendCacheResponse(stream, 0, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Type: v1.ResponseType_MapEvent, Message: msg})
}

func startProxy(t *testing.T, address string, protocol int32, baseID int32) (string, *grpc.Server, *restartProxy) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	proxy := &restartProxy{baseID: baseID, queries: make(chan scriptedQuery, 8), invokes: make(chan scriptedInvoke, 1), controls: make(chan []byte, 1), aggregates: make(chan []byte, 1)}
	v0.RegisterNamedCacheServiceServer(server, proxy)
	if protocol == 1 {
		v1.RegisterProxyServiceServer(server, proxy)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), server, proxy
}

func watchKey(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64]) <-chan coherence.MapEvent[string, int64] {
	t.Helper()
	events := make(chan coherence.MapEvent[string, int64], 4)
	l := coherence.NewMapListener[string, int64]().OnUpdated(func(e coherence.MapEvent[string, int64]) { events <- e })
	if err := m.AddKeyListener(ctx, l, "a"); err != nil {
		t.Fatal(err)
	}
	checkUpdate(t, ctx, events)
	return events
}

func TestSessionReconnect(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprintf("v%d", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			address, server, before := startProxy(t, "127.0.0.1:0", protocol, 0)
			down, up := make(chan struct{}, 4), make(chan struct{}, 4)
			var events []<-chan coherence.MapEvent[string, int64]
			for _, format := range []string{"json", "pof"} {
				initCtx, cancelInit := context.WithCancel(ctx)
				s, err := coherence.NewSession(initCtx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithScope(format), coherence.WithFormat(format))
				cancelInit() // The session owns the established stream.
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if s.GetProtocolVersion() != protocol {
					t.Fatalf("wrong transport v%d", s.GetProtocolVersion())
				}
				m, err := coherence.GetNamedMap[string, int64](s, "one")
				if err != nil {
					t.Fatal(err)
				}
				cache, err := coherence.GetNamedCache[string, int64](s, "two")
				if err != nil {
					t.Fatal(err)
				}
				events = append(events, watchKey(t, ctx, m), watchKey(t, ctx, cache))
				s.AddSessionLifecycleListener(coherence.NewSessionLifecycleListener().
					OnDisconnected(func(coherence.SessionLifecycleEvent) { down <- struct{}{} }).
					OnReconnected(func(coherence.SessionLifecycleEvent) { up <- struct{}{} }))
			}
			wait := func(ch <-chan struct{}) {
				t.Helper()
				for range 2 {
					select {
					case <-ch:
					case <-ctx.Done():
						t.Fatal("missing session lifecycle event")
					}
				}
			}
			want := int32(2)
			if protocol == 0 {
				want = 4
			}
			for round := int32(1); round <= 3; round++ {
				server.Stop()
				wait(down)
				_, next, after := startProxy(t, address, protocol, 100*round)
				server = next
				wait(up)
				for _, updates := range events {
					checkUpdate(t, ctx, updates)
				}
				if before.streams.Load() != want || after.streams.Load() != want {
					t.Fatalf("restart %d: stream count before=%d after=%d, expected %d", round, before.streams.Load(), after.streams.Load(), want)
				}
				before = after
			}
		})
	}
}
