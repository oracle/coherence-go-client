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
	"testing"
	"testing/synctest"
	"time"

	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Respond to the two ensure calls automatically. Tests control the ordering of
// destroy events and replies through the normal v1 response dispatcher.
type topicStream struct {
	pb.ProxyService_SubChannelClient
	manager *streamManagerV1
	sent    chan int64
	proxyID int32
	sendErr error
	closed  []topics.TopicServiceRequestType
}

func (s *topicStream) Send(req *pb.ProxyRequest) error {
	op := &topics.TopicServiceRequest{}
	if err := req.GetMessage().UnmarshalTo(op); err != nil {
		return err
	}
	switch op.Type {
	case topics.TopicServiceRequestType_EnsureTopic:
		s.proxyID++
	case topics.TopicServiceRequestType_EnsureChannelCount:
	case topics.TopicServiceRequestType_DestroySubscriber, topics.TopicServiceRequestType_DestroyPublisher:
		s.closed = append(s.closed, op.Type)
		go s.complete(req.Id)
		return nil
	case topics.TopicServiceRequestType_DestroyTopic:
		var name wrapperspb.StringValue
		if op.GetProxyId() != 0 || op.Message.UnmarshalTo(&name) != nil || name.Value != "orders" {
			return errors.New("unexpected DestroyTopic payload")
		}
		if s.sendErr != nil {
			return s.sendErr
		}
		s.sent <- req.Id
		return nil
	default:
		return errors.New("unexpected topic request")
	}
	id := s.proxyID
	go func() {
		s.manager.processResponse(req.Id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{ProxyId: id}})
		s.complete(req.Id)
	}()
	return nil
}

func (s *topicStream) complete(id int64) {
	s.manager.processResponse(id, &responseMessage{complete: true})
}

func (s *topicStream) destroyed(proxyID int32) {
	var event *anypb.Any
	switch proxyID {
	case 11:
		event, _ = anypb.New(&topics.PublisherEvent{Type: topics.PublisherEventType_PublisherDestroyed})
	case 12:
		event, _ = anypb.New(&topics.SubscriberEvent{Type: topics.SubscriberEventType_SubscriberDestroyed})
	default:
		event, _ = anypb.New(&topics.NamedTopicEvent{Type: topics.TopicEventType_TopicDestroyed})
	}
	s.manager.processResponse(0, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{
		ProxyId: proxyID, Type: topics.ResponseType_Event, Message: event,
	}})
}

func newTopicStream(t *testing.T) (*topicStream, NamedTopic[int]) {
	t.Helper()
	noop := func(string, ...any) {}
	session := &Session{
		debug: noop, debugConnection: noop,
		sessOpts: &SessionOptions{Format: defaultFormat, RequestTimeout: time.Second},
		topics:   make(map[string]any), topicIDMap: newSafeIDMap(),
		publisherIDMap: newSafeIDMapInt64(), subscriberIDMap: newSafeIDMapInt64(),
	}
	s := &topicStream{sent: make(chan int64, 1)}
	s.manager = &streamManagerV1{
		session: session, proxyProtocol: topicServiceProtocol, requests: make(map[int64]proxyRequestChannel),
		eventStream: &eventStreamV1{grpcStream: s, listenerStream: newListenerStream()},
	}
	session.v1StreamManagerTopics = s.manager
	topic, err := GetNamedTopic[int](t.Context(), session, "orders")
	if err != nil {
		t.Fatal(err)
	}
	return s, topic
}

func (s *topicStream) checkClean(t *testing.T) {
	t.Helper()
	synctest.Wait()
	s.manager.mutex.RLock()
	defer s.manager.mutex.RUnlock()
	if len(s.manager.requests) != 0 {
		t.Fatalf("leaked requests: %v", s.manager.requests)
	}
}

func TestTopicDestroyMatchingComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, topic := newTopicStream(t)
		events := make(chan TopicLifecycleEvent[int], 3)
		unblock := make(chan struct{})
		defer close(unblock)
		listener := NewTopicLifecycleListener[int]().OnAny(func(e TopicLifecycleEvent[int]) {
			// Reenter the handle table and remain blocked until Destroy returns.
			if err := topic.Close(t.Context()); !errors.Is(err, ErrTopicDestroyedOrReleased) {
				t.Errorf("close from callback: %v", err)
			}
			events <- e
			<-unblock
		})
		if err := topic.AddLifecycleListener(listener); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- topic.Destroy(t.Context()) }()
		id := <-s.sent
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("Destroy returned on send: %v", err)
		default:
		}
		if err := topic.Close(t.Context()); !errors.Is(err, ErrTopicDestroyedOrReleased) {
			t.Fatalf("concurrent Close: %v", err)
		}
		if err := topic.Destroy(t.Context()); !errors.Is(err, ErrTopicDestroyedOrReleased) {
			t.Fatalf("concurrent Destroy: %v", err)
		}
		if _, err := GetNamedTopic[int](t.Context(), s.manager.session, "orders"); !errors.Is(err, ErrTopicDestroyedOrReleased) {
			t.Fatalf("lookup during destroy: %v", err)
		}
		s.complete(id + 100)
		s.manager.processResponse(id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{}})
		s.destroyed(1)
		s.destroyed(1)
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("Destroy returned before matching completion: %v", err)
		default:
		}
		if len(events) != 1 {
			t.Fatalf("expected one early event, got %d", len(events))
		}
		e := <-events
		if e.Type() != TopicDestroyed || e.Source() != topic {
			t.Fatal("wrong event or source")
		}
		replacement, err := GetNamedTopic[int](t.Context(), s.manager.session, "orders")
		if err != nil || replacement == topic {
			t.Fatalf("recreate: %v", err)
		}
		s.complete(id)
		if err = <-result; err != nil {
			t.Fatal(err)
		}
		s.destroyed(1)
		current, err := GetNamedTopic[int](t.Context(), s.manager.session, "orders")
		proxyID := s.manager.session.getTopicID("orders")
		if err != nil || current != replacement || proxyID == nil || *proxyID != 2 {
			t.Fatalf("late cleanup removed replacement: %v", err)
		}
		s.checkClean(t)
		if len(events) != 0 {
			t.Fatal("duplicate lifecycle notification")
		}
	})
}

func TestTopicDestroyStaleHandle(t *testing.T) {
	for _, kind := range []TopicLifecycleEventType{TopicDestroyed, TopicReleased} {
		t.Run(string(kind), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, old := newTopicStream(t)
				events := make(chan TopicLifecycleEvent[int], 3)
				listener := NewTopicLifecycleListener[int]().OnAny(func(e TopicLifecycleEvent[int]) { events <- e })
				if err := old.AddLifecycleListener(listener); err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				if kind == TopicDestroyed {
					go func() { s.complete(<-s.sent) }()
					if err := old.Destroy(ctx); err != nil {
						t.Fatal(err)
					}
				} else if err := old.Close(ctx); err != nil {
					t.Fatal(err)
				}
				// Completion alone must be enough to retire the old handle.
				replacement, err := GetNamedTopic[int](ctx, s.manager.session, "orders")
				if err != nil || replacement == old {
					t.Fatalf("recreate: %v", err)
				}
				s.destroyed(1)
				s.checkClean(t)
				if len(events) != 1 {
					t.Fatalf("expected one event, got %d", len(events))
				}
				if e := <-events; e.Type() != kind || e.Source() != old {
					t.Fatal("wrong lifecycle event or source")
				}
				_, pubErr := old.CreatePublisher(ctx)
				_, subErr := old.CreateSubscriber(ctx)
				for _, err := range []error{pubErr, subErr, old.CreateSubscriberGroup(ctx, "g"),
					old.DestroySubscriberGroup(ctx, "g"), old.Destroy(ctx), old.Close(ctx),
					old.AddLifecycleListener(listener), old.RemoveLifecycleListener(listener)} {
					if !errors.Is(err, ErrTopicDestroyedOrReleased) {
						t.Fatalf("stale handle returned %v", err)
					}
				}
				if err := replacement.Close(ctx); err != nil {
					t.Fatalf("stale operation invalidated replacement: %v", err)
				}
				s.checkClean(t)
			})
		})
	}
}

func TestTopicDestroyFailure(t *testing.T) {
	for _, mode := range []string{"reject", "cancel", "deadline", "send", "pre-canceled", "EOF"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, topic := newTopicStream(t)
				s.failDestroy(t, topic, mode)
				s.checkClean(t)
				if len(s.sent) != 0 || s.manager.session.getTopicID("orders") == nil {
					t.Fatal("failed destroy changed the topic or sent a canceled request")
				}
				if mode != "EOF" {
					s.retryDestroy(t, topic)
				}
			})
		})
	}
}

func (s *topicStream) failDestroy(t *testing.T, topic NamedTopic[int], mode string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if mode == "pre-canceled" {
		cancel()
	}
	if mode == "send" {
		s.sendErr = io.ErrClosedPipe
	}
	result := make(chan error, 1)
	go func() { result <- topic.Destroy(ctx) }()
	want := context.Canceled
	switch mode {
	case "send":
		want = s.sendErr
	case "reject":
		msg := "denied"
		s.manager.processResponse(<-s.sent, &responseMessage{err: &msg})
		if err := <-result; err == nil || err.Error() != msg {
			t.Fatalf("expected server rejection, got %v", err)
		}
		return
	case "cancel":
		<-s.sent
		cancel()
	case "deadline":
		<-s.sent
		want = context.DeadlineExceeded
	case "EOF":
		<-s.sent
		want = io.EOF
		s.manager.eventStream.err = want
		close(s.manager.eventStream.done)
	}
	if err := <-result; !errors.Is(err, want) {
		t.Fatalf("expected %v, got %v", want, err)
	}
}

func (s *topicStream) retryDestroy(t *testing.T, topic NamedTopic[int]) {
	t.Helper()
	s.sendErr = nil
	result := make(chan error, 1)
	go func() { result <- topic.Destroy(t.Context()) }()
	id := <-s.sent
	s.complete(id - 1)
	synctest.Wait()
	select {
	case err := <-result:
		t.Fatalf("stale reply completed retry: %v", err)
	default:
	}
	s.complete(id)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if s.manager.session.getTopicID("orders") != nil {
		t.Fatal("successful destroy retained the topic")
	}
	s.checkClean(t)
}

// Publisher and subscriber IDs can collide. Their stream proxy IDs are distinct.
func (s *topicStream) children() (*topicPublisher[int], *topicSubscriber[int]) {
	session := s.manager.session
	pub := &topicPublisher[int]{session: session, manager: s.manager, publisherID: 7, proxyID: 11}
	sub := &topicSubscriber[int]{session: session, manager: s.manager, SubscriberID: 7, proxyID: 12}
	session.publishers = map[int64]any{7: pub}
	session.subscribers = map[int64]any{7: sub}
	session.publisherIDMap.Add(7, 11)
	session.subscriberIDMap.Add(7, 12)
	return pub, sub
}

func TestTopicDestroyWithOpenChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, topic := newTopicStream(t)
		pub, sub := s.children()
		unblock := make(chan struct{})
		defer close(unblock)
		events := make(chan string, 4)
		if err := pub.AddLifecycleListener(NewPublisherLifecycleListener[int]().OnAny(func(e PublisherLifecycleEvent[int]) {
			events <- string(e.Type())
			<-unblock
		})); err != nil {
			t.Fatal(err)
		}
		if err := sub.AddLifecycleListener(NewSubscriberLifecycleListener[int]().OnAny(func(e SubscriberLifecycleEvent[int]) {
			events <- string(e.Type())
			<-unblock
		})); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- topic.Destroy(t.Context()) }()
		id := <-s.sent
		s.destroyed(sub.proxyID)
		if !sub.isClosed() || pub.isClosed() {
			t.Fatal("retiring subscriber affected publisher with same ID")
		}
		s.destroyed(pub.proxyID)
		s.destroyed(1)
		s.complete(id)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		s.checkClean(t)
		if !pub.isClosed() || len(s.closed) != 0 || len(events) != 2 {
			t.Fatalf("unexpected cleanup: requests %v, notifications %d", s.closed, len(events))
		}
		got := map[string]bool{<-events: true, <-events: true}
		if !got[string(SubscriberDestroyed)] || !got[string(PublisherDestroyed)] {
			t.Fatalf("unexpected events: %v", got)
		}
	})
}

func TestTopicDestroyConcurrentChildClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newTopicStream(t)
		pub, sub := s.children()
		pubEvents := make(chan PublisherLifecycleEventType, 2)
		subEvents := make(chan SubscriberLifecycleEventType, 2)
		if err := pub.AddLifecycleListener(NewPublisherLifecycleListener[int]().OnAny(func(e PublisherLifecycleEvent[int]) { pubEvents <- e.Type() })); err != nil {
			t.Fatal(err)
		}
		if err := sub.AddLifecycleListener(NewSubscriberLifecycleListener[int]().OnAny(func(e SubscriberLifecycleEvent[int]) { subEvents <- e.Type() })); err != nil {
			t.Fatal(err)
		}
		pubClosed, subClosed := make(chan error, 1), make(chan error, 1)
		go func() { pubClosed <- pub.Close(t.Context()) }()
		go func() { subClosed <- sub.Close(t.Context()) }()
		go func() {
			listener := NewPublisherLifecycleListener[int]()
			_ = pub.AddLifecycleListener(listener)
			_ = pub.RemoveLifecycleListener(listener)
		}()
		go func() {
			listener := NewSubscriberLifecycleListener[int]()
			_ = sub.AddLifecycleListener(listener)
			_ = sub.RemoveLifecycleListener(listener)
		}()
		go s.destroyed(sub.proxyID)
		go s.destroyed(pub.proxyID)
		s.checkClean(t)
		if len(pubEvents) != 1 || len(subEvents) != 1 || !pub.isClosed() || !sub.isClosed() {
			t.Fatalf("expected one terminal event per child, got %d and %d", len(pubEvents), len(subEvents))
		}
		pubErr, subErr := <-pubClosed, <-subClosed
		if pubErr != nil && !errors.Is(pubErr, ErrPublisherClosed) {
			t.Fatal(pubErr)
		}
		if subErr != nil && !errors.Is(subErr, ErrSubscriberClosed) {
			t.Fatal(subErr)
		}
		if (<-pubEvents == PublisherReleased) != (pubErr == nil) || (<-subEvents == SubscriberReleased) != (subErr == nil) {
			t.Fatal("local and server-side close disagreed")
		}
		for _, op := range s.closed {
			if (op == topics.TopicServiceRequestType_DestroyPublisher && pubErr != nil) || (op == topics.TopicServiceRequestType_DestroySubscriber && subErr != nil) {
				t.Fatalf("server event issued a nested %v", op)
			}
		}
	})
}
