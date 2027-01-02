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

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
)

// Each request belongs to one stream. The writer may outlive its caller
// while gRPC waits for flow control, but never holds the response lock.
// Only the writer releases its slot, even if the caller has already left.
func (m *streamManagerV1) submitRequest(ctx context.Context, req *cacheRequest, kind pb.NamedCacheRequestType) (proxyRequestChannel, error) {
	if err := context.Cause(ctx); err != nil {
		return proxyRequestChannel{}, err
	}
	m.mutex.RLock()
	stream := m.eventStream
	m.mutex.RUnlock()
	select {
	case stream.writer.token() <- struct{}{}:
	case <-ctx.Done():
		return proxyRequestChannel{}, context.Cause(ctx)
	case <-stream.done:
		return proxyRequestChannel{}, ErrListenerUnavailable
	}

	route := proxyRequestChannel{stream: stream, sendErr: make(chan error, 1)}
	ack := kind == pb.NamedCacheRequestType_MapListener || kind == pb.NamedCacheRequestType_Destroy
	if ack {
		route.ack = make(chan error, 1)
	} else {
		route.inbox = newCacheInbox()
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	// Recovery itself uses EnsureCache and re-subscribes before the
	// replacement stream becomes available to ordinary operations.
	if err := context.Cause(ctx); err != nil {
		<-stream.writer.held
		return proxyRequestChannel{}, err
	}
	if stream != m.eventStream || req.Id <= m.fence || (m.view == nil && kind != pb.NamedCacheRequestType_EnsureCache &&
		kind != pb.NamedCacheRequestType_MapListener && !m.session.cacheRecovery.available()) {
		<-stream.writer.held
		return proxyRequestChannel{}, ErrListenerUnavailable
	}
	m.requests[req.Id] = route
	go func() {
		defer func() { <-stream.writer.held }()
		m.session.debugConnection("id: %v submit request: %v %v", req.Id, kind, req)
		select {
		case <-stream.done:
			return
		default:
		}
		if ctx.Err() != nil || !req.mutation.begin() {
			return
		}
		// Send may see EOF before Recv supplies the actual status.
		if err := stream.grpcStream.Send(&req.ProxyRequest); err != nil && !errors.Is(err, io.EOF) {
			route.sendErr <- err
		}
	}()
	return route, nil
}

func (m *streamManagerV1) cleanupRequest(id int64) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if q := m.requests[id].inbox; q != nil {
		q.retire()
	}
	delete(m.requests, id)
}

// A payload is provisional until Complete. A matching Error, interruption
// or cancellation discards it. Never replay a possibly applied mutation.
func (m *streamManagerV1) cacheResponse(ctx context.Context, req *cacheRequest, kind pb.NamedCacheRequestType) (*pb.NamedCacheResponse, error) {
	ctx, cancel := m.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var result *pb.NamedCacheResponse
	err := m.streamResponses(ctx, req, kind, func(r *pb.NamedCacheResponse) error {
		if result != nil {
			return fmt.Errorf("multiple %s responses", kind)
		}
		result = r
		return nil
	})
	if err != nil {
		return nil, err
	}
	switch kind {
	case pb.NamedCacheRequestType_Clear, pb.NamedCacheRequestType_Truncate, pb.NamedCacheRequestType_Index, pb.NamedCacheRequestType_PutAll:
		if result != nil {
			return nil, req.mutation.finish(fmt.Errorf("unexpected %s response", kind))
		}
	case pb.NamedCacheRequestType_EnsureCache:
		if result.GetCacheId() <= 0 {
			return nil, errors.New("missing or invalid ensured cache ID")
		}
		if result.Message != nil {
			return nil, errors.New("unexpected EnsureCache payload")
		}
	default:
		if result.GetMessage() == nil {
			return nil, req.mutation.finish(fmt.Errorf("missing %s response", kind))
		}
	}
	return result, nil
}

func (m *streamManagerV1) cacheValue(ctx context.Context, req *cacheRequest, kind pb.NamedCacheRequestType) (*anypb.Any, error) {
	result, err := m.cacheResponse(ctx, req, kind)
	return result.GetMessage(), err
}

func (m *streamManagerV1) sendForAck(ctx context.Context, req *cacheRequest, kind pb.NamedCacheRequestType) (*pendingAck, error) {
	r, err := m.submitRequest(ctx, req, kind)
	if err != nil {
		return nil, err
	}
	return &pendingAck{
		stream:  &r.stream.listenerStream,
		ack:     r.ack,
		sendErr: r.sendErr,
		cleanup: func() { m.cleanupRequest(req.Id) },
	}, nil
}
