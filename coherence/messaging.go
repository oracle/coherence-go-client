/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	messagingMaxRequests = 256
	messagingMaxBytes    = 16 << 20
)

var (
	// ErrMessagingBusy indicates that the service's pending request or byte budget was exhausted.
	ErrMessagingBusy = errors.New("messaging service request limit exceeded")
	// ErrMessagingDisconnected indicates that a handle belongs to a retired service stream.
	ErrMessagingDisconnected = errors.New("messaging service disconnected, acquire a new handle")
)

// Only opening a service and installing named handles need serialization.
// Waiters retain their own deadline. Neither the receiver nor Close takes this gate.
type messagingGate struct {
	once sync.Once
	held chan struct{}
}

func (g *messagingGate) token() chan struct{} {
	g.once.Do(func() { g.held = make(chan struct{}, 1) })
	return g.held
}

func (g *messagingGate) enter(ctx context.Context) (func(), error) {
	select {
	case g.token() <- struct{}{}:
		if err := context.Cause(ctx); err != nil {
			<-g.held
			return nil, err
		}
		return func() { <-g.held }, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func (s *Session) messagingContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.sessOpts.RequestTimeout)
}

// The caller holds the corresponding service gate. Each new subchannel gets
// its own manager. A request built with an old proxy ID stays on that manager.
func (s *Session) openMessaging(ctx context.Context, protocol V1ProxyProtocol) (*streamManagerV1, error) {
	if s.sessOpts.Format == "pof" && !s.sessOpts.POFMessaging {
		return nil, errPOFMessaging
	}
	if s.IsClosed() {
		return nil, ErrClosed
	}
	slot := &s.v1StreamManagerTopics
	if protocol == queueServiceProtocol {
		slot = &s.v1StreamManagerQueue
	}
	s.clientMutex.RLock()
	m := *slot
	s.clientMutex.RUnlock()
	if m != nil {
		select {
		case <-m.eventStream.done:
			m.retireMessaging()
		default:
			return m, nil
		}
	}
	m, err := openStreamManager(ctx, s, protocol)
	if err != nil {
		return nil, err
	}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() {
		m.eventStream.cancel()
		return nil, ErrClosed
	}
	select {
	case <-m.eventStream.done:
		return nil, m.messagingFailure()
	default:
		*slot = m
	}
	return m, nil
}

func (s *Session) topicService(ctx context.Context) (*streamManagerV1, error) {
	leave, err := s.topicGate.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return s.openMessaging(ctx, topicServiceProtocol)
}

// Called after publishing stream.done, or by a concurrent re-acquisition.
// A late loss notification must never detach a replacement's handles.
func (m *streamManagerV1) retireMessaging() {
	s := m.session
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.v1StreamManagerQueue == m || s.drainingQueues[m] {
		if s.v1StreamManagerQueue == m {
			s.v1StreamManagerQueue = nil
		}
		delete(s.drainingQueues, m)
		for _, name := range m.queueNames {
			delete(s.queues, name)
			s.queueIDMap.Remove(name)
		}
		clear(m.queueNames)
	}
	if s.v1StreamManagerTopics == m {
		s.v1StreamManagerTopics = nil
		clear(s.topics)
		clear(s.publishers)
		clear(s.subscribers)
		s.topicIDMap.Clear()
		s.publisherIDMap.Clear()
		s.subscriberIDMap.Clear()
	}
}

func (s *Session) closeMessaging() {
	s.clientMutex.RLock()
	managers := []*streamManagerV1{s.v1StreamManagerQueue, s.v1StreamManagerTopics}
	for m := range s.drainingQueues {
		managers = append(managers, m)
	}
	s.clientMutex.RUnlock()
	for _, m := range managers {
		if m != nil {
			m.eventStream.cancel()
			m.retireMessaging()
		}
	}
}

func (m *streamManagerV1) messagingFailure() error {
	if m.session.IsClosed() {
		return ErrClosed
	}
	if err := m.eventStream.err; err != nil {
		return fmt.Errorf("%w: %w", ErrMessagingDisconnected, err)
	}
	return ErrMessagingDisconnected
}

type messagingReply int

const (
	replyAck messagingReply = iota
	replyPayload
	replyID
	replyEnvelope
)

// A unary service request may deliver one envelope before its terminal
// response. No receiver waits on the caller, even after cancellation.
type messagingRequest struct {
	kind     messagingReply
	terminal chan error
	received bool
	payload  *anypb.Any
	id       int32
	bytes    int
}

// dispatchMessaging is called with m.mutex held. Only the first terminal
// response wins. ID zero is reserved for unsolicited lifecycle events.
func (m *streamManagerV1) dispatchMessaging(id int64, r *messagingRequest, resp *responseMessage) {
	var err error
	switch {
	case resp.err != nil:
		err = errors.New(*resp.err)
	case resp.complete:
		if r.kind != replyAck && !r.received {
			err = errors.New("missing messaging response before Complete")
		}
	case r.received:
		err = errors.New("duplicate messaging response")
	default:
		switch {
		case m.proxyProtocol == queueServiceProtocol && resp.namedQueueResponse != nil && resp.namedQueueResponse.Type == pb.NamedQueueResponseType_Message:
			r.id, r.payload = resp.namedQueueResponse.QueueId, resp.namedQueueResponse.Message
		case m.proxyProtocol == topicServiceProtocol && resp.namedTopicResponse != nil && resp.namedTopicResponse.Type == topics.ResponseType_Message:
			r.id, r.payload = resp.namedTopicResponse.ProxyId, resp.namedTopicResponse.Message
		default:
			err = errors.New("unexpected messaging response envelope")
		}
		if err == nil {
			n := proto.Size(r.payload)
			switch {
			case r.kind == replyID && r.id == 0:
				err = errors.New("missing messaging proxy ID")
			case r.kind == replyPayload && r.payload == nil:
				err = errors.New("missing messaging payload")
			case n > messagingMaxBytes-m.messagingBytes:
				err = ErrMessagingBusy
			default:
				m.messagingBytes += n
				r.bytes += n
				r.received = true
				return
			}
		}
	}
	delete(m.requests, id)
	r.terminal <- err
}

// messagingCall never resubmits. Once Send starts, cancellation can only
// retire the local waiter. The mutation may have been applied remotely.
func (m *streamManagerV1) messagingCall(ctx context.Context, req *pb.ProxyRequest, kind messagingReply) (*messagingRequest, error) {
	ctx, cancel := m.session.messagingContext(ctx)
	defer cancel()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if m.session.IsClosed() {
		return nil, ErrClosed
	}
	if m.proxyProtocol == queueServiceProtocol {
		s := m.session
		s.clientMutex.Lock()
		if m != s.v1StreamManagerQueue && !s.drainingQueues[m] {
			s.clientMutex.Unlock()
			return nil, ErrMessagingDisconnected
		}
		m.queueCalls++
		s.clientMutex.Unlock()
		defer m.finishQueueCall()
	}
	n := proto.Size(req)
	m.mutex.Lock()
	if len(m.requests) >= messagingMaxRequests || n > messagingMaxBytes-m.messagingBytes {
		m.mutex.Unlock()
		return nil, ErrMessagingBusy
	}
	r := &messagingRequest{kind: kind, terminal: make(chan error, 1)}
	m.requests[req.Id] = proxyRequestChannel{messaging: r}
	m.messagingBytes += n
	m.mutex.Unlock()
	defer func() {
		m.mutex.Lock()
		delete(m.requests, req.Id)
		m.messagingBytes -= r.bytes + n
		m.mutex.Unlock()
	}()

	// gRPC Send can wait for flow control. Only one writer per stream can
	// outlive its caller. It owns the request bytes until Send returns.
	stream := m.eventStream
	select {
	case m.writer.token() <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-stream.done:
		return nil, m.messagingFailure()
	}
	sent := make(chan error, 1)
	// Transfer the byte reservation to the active sender.
	size := n
	n = 0
	go func() {
		err := m.sendMessaging(ctx, req)
		m.mutex.Lock()
		m.messagingBytes -= size
		m.mutex.Unlock()
		<-m.writer.held
		sent <- err
	}()
	select {
	case err := <-sent:
		// gRPC may return EOF here before Recv supplies the actual status.
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-stream.done:
	}
	select {
	case err := <-r.terminal:
		return r, err
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-stream.done:
		// Complete can be immediately followed by stream EOF.
		select {
		case err := <-r.terminal:
			return r, err
		default:
			return nil, m.messagingFailure()
		}
	}
}

func (m *streamManagerV1) sendMessaging(ctx context.Context, req *pb.ProxyRequest) error {
	if m.session.IsClosed() {
		return ErrClosed
	}
	select {
	case <-m.eventStream.done:
		return m.messagingFailure()
	default:
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	return m.eventStream.grpcStream.Send(req)
}

func (m *streamManagerV1) messagingValue(ctx context.Context, req *pb.ProxyRequest) (*anypb.Any, error) {
	r, err := m.messagingCall(ctx, req, replyPayload)
	if err != nil {
		return nil, err
	}
	return r.payload, nil
}
