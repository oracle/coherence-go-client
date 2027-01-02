/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Exercise the real send and receive loops without a cluster. Only the test
// writes replies to listener requests, including late and unrelated replies.
type listenerServer struct {
	pb.UnimplementedNamedCacheServiceServer
	pb1.UnimplementedProxyServiceServer
	calls chan listenerCall
	init  func() *pb1.InitResponse
	eof   bool
}

type listenerCall struct {
	respond                               func(*pb1.ProxyResponse) error
	row                                   func([]byte, []byte) error
	payload                               *anypb.Any
	cacheID                               int32
	request                               pb1.NamedCacheRequestType
	subscribe, lite, priming, synchronous bool
	filterID                              int64
	reply                                 func(string) error
}

func (c listenerCall) send(t testing.TB, replies ...string) {
	t.Helper()
	for _, reply := range replies {
		if err := c.reply(reply); err != nil {
			t.Fatal(err)
		}
	}
}

func (s *listenerServer) Events(stream pb.NamedCacheService_EventsServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if req.Type == pb.MapListenerRequest_INIT {
			if err = stream.Send(&pb.MapListenerResponse{ResponseType: &pb.MapListenerResponse_Subscribed{Subscribed: &pb.MapListenerSubscribedResponse{Uid: req.Uid}}}); err != nil {
				return err
			}
			continue
		}
		if s.eof {
			return nil
		}
		call := listenerCall{subscribe: req.Subscribe, lite: req.Lite, priming: req.Priming, filterID: req.FilterId}
		call.reply = func(reply string) error {
			resp := &pb.MapListenerResponse{}
			switch reply {
			case "reject":
				resp.ResponseType = &pb.MapListenerResponse_Error{Error: &pb.MapListenerErrorResponse{Uid: req.Uid, Message: "rejected"}}
			case "unrelated":
				resp.ResponseType = &pb.MapListenerResponse_Subscribed{Subscribed: &pb.MapListenerSubscribedResponse{Uid: "different"}}
			case "ack", "intermediate":
				if (reply == "ack") == req.Subscribe {
					resp.ResponseType = &pb.MapListenerResponse_Subscribed{Subscribed: &pb.MapListenerSubscribedResponse{Uid: req.Uid}}
				} else {
					resp.ResponseType = &pb.MapListenerResponse_Unsubscribed{Unsubscribed: &pb.MapListenerUnsubscribedResponse{Uid: req.Uid}}
				}
			default:
				event := scriptEvent(req.FilterId, reply)
				resp.ResponseType = &pb.MapListenerResponse_Event{Event: &pb.MapEventResponse{Id: event.Id, Key: event.Key, NewValue: event.NewValue, FilterIds: event.FilterIds, Priming: event.Priming, Synthetic: event.Synthetic}}
			}
			return stream.Send(resp)
		}
		select {
		case s.calls <- call:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func scriptEvent(id int64, value string) *pb1.MapEventMessage {
	key, _ := NewSerializer[int](defaultFormat).Serialize(0)
	if value == "string-key" {
		key, _ = NewSerializer[string](defaultFormat).Serialize("k")
	}
	data, _ := NewSerializer[string](defaultFormat).Serialize(value)
	event := &pb1.MapEventMessage{Id: 1, Key: key, NewValue: data}
	if value == "prime" || value == "wrong-prime" {
		event.Id = 2
		event.Priming = true
		event.Synthetic = true
		if value == "wrong-prime" {
			event.Key, _ = NewSerializer[int](defaultFormat).Serialize(8)
		}
	}
	if id != 0 {
		event.FilterIds = []int64{id}
	}
	return event
}

func (s *listenerServer) SubChannel(stream pb1.ProxyService_SubChannelServer) error {
	var nextID int32
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if req.GetInit() != nil {
			init := &pb1.InitResponse{ProtocolVersion: 1}
			if s.init != nil {
				init = s.init()
			}
			err = stream.Send(&pb1.ProxyResponse{Id: req.Id, Response: &pb1.ProxyResponse_Init{Init: init}})
			if err != nil {
				return err
			}
			continue
		}
		cacheReq := &pb1.NamedCacheRequest{}
		if err = req.GetMessage().UnmarshalTo(cacheReq); err != nil {
			return err
		}
		complete := func(id int64) error {
			return stream.Send(&pb1.ProxyResponse{Id: id, Response: &pb1.ProxyResponse_Complete{Complete: &pb1.Complete{}}})
		}
		message := func(id int64, response *pb1.NamedCacheResponse) error {
			payload, err := anypb.New(response)
			if err != nil {
				return err
			}
			return stream.Send(&pb1.ProxyResponse{Id: id, Response: &pb1.ProxyResponse_Message{Message: payload}})
		}
		if cacheReq.Type == pb1.NamedCacheRequestType_EnsureCache {
			nextID++
			if err = message(req.Id, &pb1.NamedCacheResponse{CacheId: nextID}); err != nil {
				return err
			}
			if err = complete(req.Id); err != nil {
				return err
			}
			continue
		}
		if s.eof {
			return nil
		}
		op := &pb1.MapListenerRequest{}
		if cacheReq.Type == pb1.NamedCacheRequestType_MapListener {
			if err = cacheReq.GetMessage().UnmarshalTo(op); err != nil {
				return err
			}
		}
		call := listenerCall{payload: cacheReq.Message, cacheID: cacheReq.GetCacheId(), request: cacheReq.Type, subscribe: op.Subscribe, lite: op.Lite, priming: op.Priming, synchronous: op.Synchronous, filterID: op.FilterId}
		call.respond = func(frame *pb1.ProxyResponse) error {
			frame.Id = req.Id
			return stream.Send(frame)
		}
		call.row = func(key, value []byte) error {
			entry, err := anypb.New(&pb1.BinaryKeyAndValue{Key: key, Value: value})
			if cacheReq.Type == pb1.NamedCacheRequestType_Aggregate {
				entry, err = anypb.New(wrapperspb.Bytes(value))
			}
			if cacheReq.Type == pb1.NamedCacheRequestType_QueryKeys {
				entry, err = anypb.New(wrapperspb.Bytes(key))
			}
			if err != nil {
				return err
			}
			return message(req.Id, &pb1.NamedCacheResponse{CacheId: cacheReq.GetCacheId(), Message: entry})
		}
		call.reply = func(reply string) error {
			switch reply {
			case "reject":
				return stream.Send(&pb1.ProxyResponse{Id: req.Id, Response: &pb1.ProxyResponse_Error{Error: &pb1.ErrorMessage{Message: "rejected"}}})
			case "unrelated":
				return complete(-1)
			case "prior-value":
				value, err := anypb.New(wrapperspb.Bytes([]byte("\x15\"prior\"")))
				if err != nil {
					return err
				}
				return message(req.Id, &pb1.NamedCacheResponse{CacheId: cacheReq.GetCacheId(), Message: value})
			case "destroyed":
				return message(0, &pb1.NamedCacheResponse{CacheId: cacheReq.GetCacheId(), Type: pb1.ResponseType_Destroyed})
			case "intermediate":
				return message(req.Id, &pb1.NamedCacheResponse{CacheId: cacheReq.GetCacheId()})
			case "ack":
				return complete(req.Id)
			default:
				event, err := anypb.New(scriptEvent(op.FilterId, reply))
				if err != nil {
					return err
				}
				return message(0, &pb1.NamedCacheResponse{CacheId: cacheReq.GetCacheId(), Type: pb1.ResponseType_MapEvent, Message: event})
			}
		}
		select {
		case s.calls <- call:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func newListenerSession(t testing.TB, protocol string, eof bool) (*Session, <-chan listenerCall) {
	t.Helper()
	return scriptedSession(t, protocol, eof, nil)
}

func scriptedSession(t testing.TB, protocol string, eof bool, init func() *pb1.InitResponse, options ...func(*SessionOptions)) (*Session, <-chan listenerCall) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	proxy := &listenerServer{calls: make(chan listenerCall), eof: eof, init: init}
	pb.RegisterNamedCacheServiceServer(server, proxy)
	pb1.RegisterProxyServiceServer(server, proxy)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///listener", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	noop := func(string, ...any) {}
	session := &Session{
		conn: conn, firstConnectAttempted: true, debug: noop, debugConnection: noop,
		sessOpts: &SessionOptions{Format: defaultFormat, RequestTimeout: 5 * time.Second},
		maps:     make(map[string]any), caches: make(map[string]any), cacheIDMap: newSafeIDMap(),
		genericSerializer: NewSerializer[any](defaultFormat),
	}
	for _, opt := range options {
		opt(session.sessOpts)
	}
	if protocol == "v1" {
		session.v1StreamManagerCache, err = newStreamManagerV1(session, cacheServiceProtocol)
		if err != nil {
			t.Fatal(err)
		}
		m := session.v1StreamManagerCache.eventStream
		session.cacheRecovery.start(session, &m.listenerStream, m.cancel, nil)
	}
	t.Cleanup(session.Close)
	return session, proxy.calls
}

func runListenerOp(fn func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- fn() }()
	return result
}

func receiveListener[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for listener operation")
	}
	var zero T
	return zero
}

func requireListenerSuccess(t testing.TB, result <-chan error) {
	t.Helper()
	if err := receiveListener(t, result); err != nil {
		t.Fatal(err)
	}
}

func recordingListener() (MapListener[int, string], <-chan string) {
	values := make(chan string, maxPendingEvents+2)
	listener := NewMapListener[int, string]().OnAny(func(e MapEvent[int, string]) {
		value, err := e.NewValue()
		if err != nil || value == nil {
			values <- "missing value"
			return
		}
		values <- *value
	})
	return listener, values
}

func TestListenerAcknowledgement(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			session, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](session, "events")
			if err != nil {
				t.Fatal(err)
			}
			l, events := recordingListener()
			f := filters.Always()
			add := func() error { return m.AddFilterListener(t.Context(), l, f) }
			remove := func() error { return m.RemoveFilterListener(t.Context(), l, f) }
			result := runListenerOp(add)
			first := receiveListener(t, calls)
			first.send(t, "unrelated", "intermediate", "discard", "reject")
			if err = receiveListener(t, result); err == nil || !strings.Contains(err.Error(), "rejected") {
				t.Fatalf("expected rejection, got %v", err)
			}
			if len(GetFilterListenerGroupMap(m)) != 0 {
				t.Fatal("rejected filter retained")
			}

			result = runListenerOp(add)
			retry := receiveListener(t, calls)
			if !retry.subscribe || retry.filterID == 0 || first.filterID == retry.filterID {
				t.Fatal("retry did not install a fresh filter route")
			}
			first.send(t, "ack", "stale")
			retry.send(t, "before", "ack", "after")
			requireListenerSuccess(t, result)
			for _, want := range []string{"before", "after"} {
				if got := receiveListener(t, events); got != want {
					t.Fatalf("want %q, got %q", want, got)
				}
			}
			if len(GetFilterListenerGroupMap(m)) != 1 || len(GetFilterListenerGroupListeners(m, f)) != 1 {
				t.Fatal("original filter must be the only route")
			}
			result = runListenerOp(remove)
			removal := receiveListener(t, calls)
			if removal.subscribe || removal.filterID != retry.filterID {
				t.Fatal("wrong unsubscribe")
			}
			removal.send(t, "intermediate", "reject")
			if err = receiveListener(t, result); err == nil {
				t.Fatal("failed unsubscribe succeeded")
			}
			retry.send(t, "still active")
			if got := receiveListener(t, events); got != "still active" {
				t.Fatal(got)
			}
			result = runListenerOp(remove)
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, result)
			if len(GetFilterListenerGroupMap(m)) != 0 {
				t.Fatal("removed filter retained")
			}
		})
	}
}

func TestListenerRegistrationFailure(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, failure := range []string{"cancel", "deadline", "overflow", "EOF"} {
			t.Run(protocol+"/"+failure, func(t *testing.T) {
				session, calls := newListenerSession(t, protocol, failure == "EOF")
				m, err := GetNamedCache[int, string](session, "events")
				if err != nil {
					t.Fatal(err)
				}
				l, events := recordingListener()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if failure == "deadline" {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, 200*time.Millisecond)
					defer stop()
				}
				result := runListenerOp(func() error { return m.AddKeyListener(ctx, l, 0) })
				want := io.EOF
				var call listenerCall
				if failure != "EOF" {
					call = receiveListener(t, calls)
					call.send(t, "discard")
					switch failure {
					case "cancel":
						want = context.Canceled
						cancel()
					case "deadline":
						want = context.DeadlineExceeded
					case "overflow":
						want = errListenerOverflow
						for range maxPendingEvents {
							call.send(t, "discard")
						}
					}
				}
				if err = receiveListener(t, result); !errors.Is(err, want) {
					t.Fatalf("want %v, got %v", want, err)
				}
				if len(GetKeyListenerGroupMap(m)) != 0 {
					t.Fatal("failed key route retained")
				}
				if failure == "EOF" {
					// The next send fails on this terminal stream. Neither
					// the failed read nor the failed send may leave a route.
					if err = m.AddKeyListener(t.Context(), l, 0); err == nil || len(GetKeyListenerGroupMap(m)) != 0 {
						t.Fatal("registration survived a closed stream")
					}
					requireNoPendingListener(t, m)
					return
				}
				undo := receiveListener(t, calls)
				if undo.subscribe {
					t.Fatal("missing compensating unsubscribe")
				}
				result = runListenerOp(func() error { return m.AddKeyListener(t.Context(), l, 0) })
				call.send(t, "discard", "ack")
				undo.send(t, "ack")
				retry := receiveListener(t, calls)
				retry.send(t, "retry", "ack")
				requireListenerSuccess(t, result)
				requireNoPendingListener(t, m)
				if got := receiveListener(t, events); got != "retry" {
					t.Fatalf("unexpected event %q", got)
				}
			})
		}
	}
}

func TestListenerUpgradeAndCallbackRemoval(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			session, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](session, "events")
			if err != nil {
				t.Fatal(err)
			}
			lite, values := recordingListener()
			result := runListenerOp(func() error { return m.AddKeyListenerLite(t.Context(), lite, 0) })
			initial := receiveListener(t, calls)
			if !initial.lite || !initial.subscribe {
				t.Fatal("expected lite subscribe")
			}
			initial.send(t, "ack")
			requireListenerSuccess(t, result)

			removed := make(chan error, 1)
			full := NewMapListener[int, string]()
			full.SetSynchronous()
			full.OnInserted(func(e MapEvent[int, string]) {
				value, err := e.NewValue()
				if err != nil || value == nil || *value != "full" {
					removed <- errors.New("unexpected full event")
					return
				}
				removed <- m.RemoveKeyListener(t.Context(), full, 0)
			})
			upgrade := func() error { return m.AddKeyListener(t.Context(), full, 0) }
			result = runListenerOp(upgrade)
			failed := receiveListener(t, calls)
			failed.send(t, "during upgrade", "reject")
			if err = receiveListener(t, result); err == nil {
				t.Fatal("expected failed upgrade")
			}
			if got := receiveListener(t, values); got != "during upgrade" {
				t.Fatal(got)
			}
			if listeners := GetKeyListenerGroupListeners(m, 0); len(listeners) != 1 || listeners[0] != lite {
				t.Fatal("failed upgrade changed membership")
			}

			result = runListenerOp(upgrade)
			upgraded := receiveListener(t, calls)
			if upgraded.lite || !upgraded.subscribe {
				t.Fatal("expected full subscribe")
			}
			upgraded.send(t, "ack")
			requireListenerSuccess(t, result)

			// Adding a lite member to a full group must not reduce the payload.
			another := NewMapListener[int, string]()
			if err = m.AddKeyListenerLite(t.Context(), another, 0); err != nil {
				t.Fatal(err)
			}
			for _, l := range []MapListener[int, string]{lite, another} {
				if err = m.RemoveKeyListener(t.Context(), l, 0); err != nil {
					t.Fatal(err)
				}
			}
			upgraded.send(t, "full")
			removal := receiveListener(t, calls)
			if removal.subscribe || removal.lite {
				t.Fatal("expected full unsubscribe")
			}
			removal.send(t, "ack")
			requireListenerSuccess(t, removed)
			if len(GetKeyListenerGroupMap(m)) != 0 {
				t.Fatal("listener retained after callback removal")
			}
		})
	}
}

func TestListenerSetupRollback(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, kind := range []string{"map", "cache"} {
			t.Run(protocol+"/"+kind, func(t *testing.T) {
				session, calls := newListenerSession(t, protocol, false)
				create := func() error {
					opts := WithNearCache(&NearCacheOptions{HighUnits: 10})
					if kind == "map" {
						_, err := GetNamedMap[int, string](session, "near", opts)
						return err
					}
					_, err := GetNamedCache[int, string](session, "near", opts)
					return err
				}
				result := runListenerOp(create)
				receiveListener(t, calls).send(t, "early", "reject")
				if err := receiveListener(t, result); err == nil || !strings.Contains(err.Error(), "rejected") {
					t.Fatalf("expected constructor rejection, got %v", err)
				}
				if session.getNamedMapClient("near") != nil || session.getNamedCacheClient("near") != nil || session.cacheIDMap.Get("near") != nil || len(session.lifecycleListeners) != 0 {
					t.Fatal("failed handle, cache ID or reconnect listener retained")
				}
				result = runListenerOp(create)
				receiveListener(t, calls).send(t, "early", "ack", "late")
				requireListenerSuccess(t, result)
				if err := create(); err != nil {
					t.Fatal(err)
				}
				if len(session.listenerHandles()) != 1 {
					t.Fatal("expected a single initialized handle")
				}
			})
		}
	}
}

func TestListenerCanceledRemoval(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			session, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](session, "events")
			if err != nil {
				t.Fatal(err)
			}
			l, events := recordingListener()
			result := runListenerOp(func() error { return m.AddListenerLite(t.Context(), l) })
			initial := receiveListener(t, calls)
			initial.send(t, "ack")
			requireListenerSuccess(t, result)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result = runListenerOp(func() error { return m.RemoveListener(ctx, l) })
			removal := receiveListener(t, calls)
			cancel()
			if err = receiveListener(t, result); !errors.Is(err, context.Canceled) {
				t.Fatalf("want canceled, got %v", err)
			}
			restore := receiveListener(t, calls)
			if !restore.subscribe || !restore.lite || initial.filterID != restore.filterID {
				t.Fatal("wrong compensating subscribe")
			}
			removal.send(t, "ack")
			restore.send(t, "ack", "retained")
			if got := receiveListener(t, events); got != "retained" {
				t.Fatal(got)
			}
			result = runListenerOp(func() error { return m.RemoveListener(t.Context(), l) })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, result)
		})
	}
}

func requireNoPendingListener(t *testing.T, m NamedMap[int, string]) {
	t.Helper()
	bc := m.getBaseClient()
	if len(bc.listeners.set.changes) != 0 {
		t.Fatal("listener operation still pending")
	}
	if manager := bc.session.v1StreamManagerCache; manager != nil {
		manager.mutex.Lock()
		defer manager.mutex.Unlock()
		if len(manager.requests) != 0 {
			t.Fatalf("%d pending requests", len(manager.requests))
		}
	} else {
		bc.mutex.RLock()
		defer bc.mutex.RUnlock()
		bc.eventManager.mutex.RLock()
		defer bc.eventManager.mutex.RUnlock()
		if bc.eventManager.pending != nil {
			t.Fatal("pending listener operation retained")
		}
	}
}

// The server can send more events than the callback queue's normal threshold
// while the first callback waits for its own unsubscribe acknowledgement.
func TestListenerCallbackBurst(t *testing.T) {
	const burst = maxPendingEvents + 16
	for _, protocol := range []string{"v0", "v1"} {
		for _, outcome := range []string{"ack", "cancel"} {
			t.Run(protocol+"/"+outcome, func(t *testing.T) {
				session, calls := newListenerSession(t, protocol, false)
				m, err := GetNamedMap[int, string](session, "burst")
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				values := make(chan string, burst+2)
				removed := make(chan error, 1)
				listener := NewMapListener[int, string]()
				listener.OnInserted(func(event MapEvent[int, string]) {
					value, err := event.NewValue()
					if err != nil || value == nil {
						values <- "missing"
						return
					}
					if *value == "start" {
						removed <- m.RemoveKeyListener(ctx, listener, 0)
						return
					}
					values <- *value
				})
				add := func() error { return m.AddKeyListener(t.Context(), listener, 0) }
				result := runListenerOp(add)
				initial := receiveListener(t, calls)
				initial.send(t, "ack")
				requireListenerSuccess(t, result)
				initial.send(t, "start")
				removal := receiveListener(t, calls)
				for i := range burst {
					initial.send(t, strconv.Itoa(i))
				}
				if outcome == "cancel" {
					cancel()
					if err = receiveListener(t, removed); !errors.Is(err, context.Canceled) {
						t.Fatalf("removal returned %v", err)
					}
					restore := receiveListener(t, calls)
					if !restore.subscribe {
						t.Fatal("missing resubscription")
					}
					removal.send(t, "ack")
					restore.send(t, "ack", "restored")
				} else {
					removal.send(t, "ack")
					requireListenerSuccess(t, removed)
				}
				for i := range burst {
					if got := receiveListener(t, values); got != strconv.Itoa(i) {
						t.Fatalf("event %d: got %s", i, got)
					}
				}
				if outcome == "cancel" {
					if got := receiveListener(t, values); got != "restored" {
						t.Fatal(got)
					}
					result = runListenerOp(func() error { return m.RemoveKeyListener(t.Context(), listener, 0) })
					receiveListener(t, calls).send(t, "ack")
					requireListenerSuccess(t, result)
				}
				requireNoPendingListener(t, m)
				if len(GetKeyListenerGroupMap(m)) != 0 {
					t.Fatal("callback removal left a route")
				}
			})
		}
	}
}

// Exercise the string/string instantiation used by the standalone event
// suite, including the conversion to MapEvent inside the callback worker.
func TestListenerStringMapCallback(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			session, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[string, string](session, "strings")
			if err != nil {
				t.Fatal(err)
			}
			got := make(chan MapEvent[string, string], 1)
			l := NewMapListener[string, string]().OnInserted(func(e MapEvent[string, string]) { got <- e })
			result := runListenerOp(func() error { return m.AddListener(t.Context(), l) })
			call := receiveListener(t, calls)
			call.send(t, "ack")
			requireListenerSuccess(t, result)
			call.send(t, "string-key")
			event := receiveListener(t, got)
			key, err := event.Key()
			if err != nil || key == nil || *key != "k" {
				t.Fatalf("unexpected key %v, %v", key, err)
			}
			value, err := event.NewValue()
			if err != nil || value == nil || *value != "string-key" {
				t.Fatalf("unexpected value %v, %v", value, err)
			}
		})
	}
}
