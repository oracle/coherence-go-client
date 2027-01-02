/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/anypb"
)

type messagingWire struct {
	pb.ProxyService_SubChannelClient
	send func(*pb.ProxyRequest) error
}

func (w *messagingWire) Send(r *pb.ProxyRequest) error { return w.send(r) }

func TestMessagingTopicErrors(t *testing.T) {
	stream, _ := newTopicStream(t)
	m := stream.manager
	session := m.session
	const reason = "operation refused"
	wire := &messagingWire{send: func(r *pb.ProxyRequest) error {
		msg := reason
		m.processResponse(r.Id, &responseMessage{err: &msg})
		stream.complete(r.Id)
		return nil
	}}
	m.eventStream.grpcStream = wire
	ctx := t.Context()
	publisher, e1 := CreatePublisher[int](ctx, session, "orders")
	subscriber, e2 := CreateSubscriber[int](ctx, session, "orders")
	rows, e3 := m.receiveTopic(ctx, 10, nil)
	commit, e4 := m.commit(ctx, 10, 0, &topics.TopicPosition{})
	result, e5 := m.publishValues(ctx, 11, 0, [][]byte{{1}})
	if publisher != nil || subscriber != nil || rows != nil || commit != nil || result != nil {
		t.Fatal("server rejection returned data")
	}
	for i, err := range []error{e1, e2, e3, e4, e5, m.destroyPublisherOrSubscriber(ctx, 11, topics.TopicServiceRequestType_DestroyPublisher),
		m.destroySubscriberGroup(ctx, 10, "group"), m.ensureSubscriberGroup(ctx, "orders", "group", nil)} {
		if err == nil || err.Error() != reason || errors.Is(err, ErrUncertainMutation) {
			t.Fatalf("operation %d: %v", i, err)
		}
	}
	wire.send = func(*pb.ProxyRequest) error { return io.ErrClosedPipe }
	if _, err := m.publishValues(ctx, 11, 0, [][]byte{{1}}); !errors.Is(err, io.ErrClosedPipe) || !errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	if len(m.requests) != 0 || m.messagingBytes != 0 {
		t.Fatal("failed request retained")
	}
}

func TestMessagingTerminal(t *testing.T) {
	for _, mode := range []string{"empty", "missing", "duplicate", "malformed", "event", "wrong service", "after row", "success", "overflow"} {
		t.Run(mode, func(t *testing.T) {
			stream, _ := newTopicStream(t)
			m := stream.manager
			m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
				payload, _ := anypb.New(&topics.SimpleReceiveResponse{})
				row := &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: payload}}
				stream.complete(req.Id + 1)
				switch mode {
				case "empty":
				case "missing":
					m.processResponse(req.Id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{}})
				case "malformed":
					m.processResponseMessage(req.Id, &responseMessage{message: &anypb.Any{TypeUrl: namedTopicResponseTypeURL, Value: []byte{255}}})
				case "event":
					row.namedTopicResponse.Type = topics.ResponseType_Event
					m.processResponse(req.Id, row)
				case "wrong service":
					m.processResponse(req.Id, &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{Message: payload}})
				case "duplicate":
					m.processResponse(req.Id, row)
					m.processResponse(req.Id, row)
				case "after row":
					m.processResponse(req.Id, row)
					reason := "failed after payload"
					m.processResponse(req.Id, &responseMessage{err: &reason})
				case "success":
					m.processResponse(req.Id, row)
				case "overflow":
					payload.Value = make([]byte, messagingMaxBytes)
					m.processResponse(req.Id, row)
				}
				stream.complete(req.Id)
				return nil
			}}
			_, err := m.receiveTopic(t.Context(), 1, nil)
			if (err == nil) != (mode == "success") || (mode == "overflow" && !errors.Is(err, ErrMessagingBusy)) {
				t.Fatalf("%s: %v", mode, err)
			}
			if len(m.requests) != 0 || m.messagingBytes != 0 {
				t.Fatal("response retained")
			}
		})
	}
}

func TestMessagingCancelBlockedWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, _ := newTopicStream(t)
		m := stream.manager
		sent := make(chan int64, 2)
		unblock := make(chan struct{})
		m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error { sent <- req.Id; <-unblock; return nil }}
		ctx, cancel := context.WithCancel(t.Context())
		run := func(ctx context.Context) <-chan error {
			return runListenerOp(func() error { return m.destroySubscriberGroup(ctx, 2, "g") })
		}
		first := run(ctx)
		old := <-sent
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) || !errors.Is(err, ErrUncertainMutation) {
			t.Error(err)
		}
		stream.complete(old)
		if err := <-run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		ctx2, cancel2 := context.WithCancel(t.Context())
		pending := make([]<-chan error, messagingMaxRequests)
		for i := range pending {
			pending[i] = run(ctx2)
		}
		synctest.Wait()
		if err := <-run(t.Context()); !errors.Is(err, ErrMessagingBusy) {
			t.Fatal(err)
		}
		cancel2()
		for _, ch := range pending {
			if err := <-ch; !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertainMutation) {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		close(unblock)
		synctest.Wait()
		if len(sent) != 0 {
			t.Fatal("sent a cancelled operation")
		}
		next := run(t.Context())
		id := <-sent
		stream.complete(old)
		synctest.Wait()
		select {
		case err := <-next:
			t.Fatal("late terminal acknowledged a new request", err)
		default:
		}
		stream.complete(id)
		if err := <-next; err != nil {
			t.Fatal(err)
		}
		stream.checkClean(t)
		if m.messagingBytes != 0 {
			t.Fatal("bytes leaked")
		}
	})
}

// Use real gRPC stream contexts to exercise cancellation during Init,
// concurrent acquisition, independent service loss and explicit re-open.
type messagingServer struct {
	format string
	pb.UnimplementedProxyServiceServer
	opens    atomic.Int32
	requests atomic.Int32
	ready    chan struct{}
	pending  chan struct{}
}

func (s *messagingServer) SubChannel(stream pb.ProxyService_SubChannelServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	init := req.GetInit()
	if init.GetScope() != "tenant" || init.GetFormat() != s.format || init.GetProtocolVersion() != 1 || init.GetSupportedProtocolVersion() != 1 {
		return errors.New("wrong Init parameters")
	}
	if init.Protocol == string(topicServiceProtocol) {
		return status.Error(codes.FailedPrecondition, "no topics")
	}
	if init.Protocol != string(queueServiceProtocol) {
		return errors.New("unexpected service")
	}
	generation := s.opens.Add(1)
	if generation == 1 {
		close(s.ready)
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	if err = stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Init{Init: &pb.InitResponse{ProtocolVersion: 1}}}); err != nil {
		return err
	}
	for {
		req, err = stream.Recv()
		if err != nil {
			return err
		}
		s.requests.Add(1)
		op := &pb.NamedQueueRequest{}
		if err = req.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		switch op.Type {
		case pb.NamedQueueRequestType_EnsureQueue:
			a, _ := anypb.New(&pb.NamedQueueResponse{QueueId: 7})
			if err = stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Message{Message: a}}); err != nil {
				return err
			}
		case pb.NamedQueueRequestType_Clear:
			return status.Error(codes.Unavailable, "lost queue")
		case pb.NamedQueueRequestType_PollHead:
			close(s.pending)
			<-stream.Context().Done()
			return stream.Context().Err()
		default:
			return errors.New("unexpected request")
		}
		if err = stream.Send(&pb.ProxyResponse{Id: req.Id, Response: &pb.ProxyResponse_Complete{Complete: &pb.Complete{}}}); err != nil {
			return err
		}
	}
}

func TestMessagingServiceLifetime(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) { testMessagingServiceLifetime(t, format) })
	}
}

func testMessagingServiceLifetime(t *testing.T, format string) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	proxy := &messagingServer{format: format, ready: make(chan struct{}), pending: make(chan struct{})}
	pb.RegisterProxyServiceServer(server, proxy)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	options := []func(*SessionOptions){WithScope("tenant"), WithFormat(format)}
	if format == "pof" {
		options = append(options, WithPOFMessaging())
	}
	s, err := configuredSession(ctx, options...)
	if err != nil {
		t.Fatal(err)
	}
	s.conn, err = grpc.NewClient("passthrough:///messaging", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	open := func(ctx context.Context) (NamedQueue[int32], error) { return GetNamedQueue[int32](ctx, s, "q", Queue) }
	first, cancelInit := context.WithCancel(ctx)
	result := runListenerOp(func() error { _, err := open(first); return err })
	select {
	case <-proxy.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelInit()
	if err = <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	const callers = 12
	handles := make(chan NamedQueue[int32], callers)
	for range callers {
		go func() {
			q, e := open(ctx)
			if e != nil {
				t.Error(e)
			}
			handles <- q
		}()
	}
	q := <-handles
	for i := 1; i < callers; i++ {
		if <-handles != q {
			t.Fatal("duplicate handle")
		}
	}
	if q == nil || proxy.opens.Load() != 2 || proxy.requests.Load() != 1 {
		t.Fatal("concurrent ensure was not shared")
	}
	if _, err = GetNamedTopic[string](ctx, s, "orders"); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if again, e := open(ctx); e != nil || again != q {
		t.Fatal("topic failure disrupted queue")
	}
	if err = q.OfferTail(first, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = q.PollHead(first); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	if err = q.Clear(first); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = q.Clear(ctx); status.Code(err) != codes.Unavailable || !errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	fresh, err := open(ctx)
	if err != nil || fresh == q || proxy.opens.Load() != 3 || proxy.requests.Load() != 3 {
		t.Fatalf("failed reacquisition or replay: %v", err)
	}
	if err = q.Clear(ctx); !errors.Is(err, ErrQueueDestroyedOrReleased) {
		t.Fatal(err)
	}
	waiting := runListenerOp(func() error { _, err := fresh.PollHead(ctx); return err })
	select {
	case <-proxy.pending:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Close()
	if err = <-waiting; !errors.Is(err, ErrUncertainMutation) {
		t.Fatalf("shutdown lost pending poll outcome: %v", err)
	}
	if _, err = open(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err = GetNamedTopic[string](ctx, s, "orders"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// A peer notification can precede the result of our own destroy request.
// Reentrant listeners must not block the receiver or dispatch a second destroy.
func TestMessagingQueueDestroy(t *testing.T) {
	for _, reject := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			s, err := configuredSession(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			reqs := make(chan int64, 2)
			wire := &messagingWire{}
			m := &streamManagerV1{session: s, proxyProtocol: queueServiceProtocol, requests: make(map[int64]proxyRequestChannel),
				eventStream: &eventStreamV1{listenerStream: newListenerStream(), grpcStream: wire}}
			s.v1StreamManagerQueue = m
			var id int32
			wire.send = func(r *pb.ProxyRequest) error {
				var op pb.NamedQueueRequest
				if e := r.GetMessage().UnmarshalTo(&op); e != nil {
					return e
				}
				switch op.Type {
				case pb.NamedQueueRequestType_EnsureQueue:
					id++
					m.processResponse(r.Id, &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: id}})
					m.processResponse(r.Id, &responseMessage{complete: true})
				case pb.NamedQueueRequestType_Destroy:
					reqs <- r.Id
				default:
					return errors.New("unexpected request")
				}
				return nil
			}
			q, err := GetNamedDeQueue[int](t.Context(), s, "orders")
			if err != nil {
				t.Fatal(err)
			}
			callbacks := make(chan bool, 2)
			unblock := make(chan struct{})
			defer close(unblock)
			err = q.AddLifecycleListener(NewQueueLifecycleListener[int]().OnDestroyed(func(event QueueLifecycleEvent[int]) {
				callbacks <- event.Source() == q && errors.Is(q.Destroy(t.Context()), ErrQueueDestroyedOrReleased)
				<-unblock
			}))
			if err != nil {
				t.Fatal(err)
			}
			result := runListenerOp(func() error { return q.Destroy(t.Context()) })
			request := <-reqs
			event := &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: 1, Type: pb.NamedQueueResponseType_Destroyed}}
			m.processResponse(0, event)
			m.processResponse(request+5, &responseMessage{complete: true})
			synctest.Wait()
			if len(callbacks) != 1 || !<-callbacks || len(result) != 0 || len(reqs) != 0 {
				t.Fatal("destroy event acknowledged a request or dispatched another destroy")
			}
			replacement, err := GetNamedDeQueue[int](t.Context(), s, "orders")
			if err != nil || replacement == q {
				t.Fatalf("replacement: %v", err)
			}
			if reject {
				reason := "destroy refused"
				m.processResponse(request, &responseMessage{err: &reason})
			}
			m.processResponse(request, &responseMessage{complete: true})
			if err = <-result; (reject && (err == nil || err.Error() != "destroy refused")) || (!reject && err != nil) {
				t.Fatalf("destroy result %v", err)
			}
			m.processResponse(0, event)
			current, err := GetNamedDeQueue[int](t.Context(), s, "orders")
			if err != nil || current != replacement || len(callbacks) != 0 || len(m.requests) != 0 {
				t.Fatal("late response affected replacement")
			}
		})
	}
}
