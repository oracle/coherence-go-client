/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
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

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
)

// All active page streams on a handle share one lifetime. A gap also
// invalidates a stream blocked between its provisional data and Complete.
type pageGeneration struct {
	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (g *pageGeneration) bind() (context.Context, context.CancelCauseFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ctx == nil {
		g.ctx, g.cancel = context.WithCancelCause(context.Background())
	}
	return context.WithCancelCause(g.ctx)
}

func (bc *baseClient[K, V]) invalidatePages() {
	g := &bc.pages
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cancel != nil {
		g.cancel(ErrOrderedQueryInvalidated)
		g.ctx, g.cancel = nil, nil
	}
}

func invalidatePages(handles ...any) {
	for _, handle := range handles {
		if h, ok := handle.(interface{ invalidatePages() }); ok {
			h.invalidatePages()
		}
	}
}

// Each cursor, diagnostic or guarded call owns its stream and ensured ID.
// Only use the ordinary cache request builders. The shared demultiplexer
// permits legacy zero cache IDs and streaming data before completion.
type controlStream struct {
	ctx         context.Context
	cancel      context.CancelCauseFunc
	builder     streamManagerV1
	rpc         pb.ProxyService_SubChannelClient
	cacheID     int32
	info        CacheServiceInfo
	lifetime    context.Context
	handleError func() error
}

func (s *controlStream) open(session *Session, name string, version int32) error {
	if err := s.active(); err != nil {
		return err
	}
	s.builder.session = session
	s.builder.proxyProtocol = cacheServiceProtocol
	rpc, err := pb.NewProxyServiceClient(session.conn).SubChannel(s.ctx)
	if err != nil {
		return err
	}
	s.rpc = rpc
	req := s.builder.newInitRequest()
	req.GetInit().ProtocolVersion = version
	if err = rpc.Send(req); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	header, err := s.read(req.Id)
	if err != nil {
		return err
	}
	s.info = session.sessOpts.cacheInfo(header.GetInit())
	selected := s.info.ProtocolVersion
	if selected < 1 || selected > version {
		return errors.New("invalid cache control negotiation")
	}
	if selected != version {
		if version == 4 {
			return nil
		}
		return fmt.Errorf("%w: ordered pages require CacheService 3", ErrUnsupportedOperation)
	}
	ensure, err := s.builder.newEnsureCacheRequest(name)
	if err != nil {
		return err
	}
	response, err := s.exchange(ensure, true, false)
	if err != nil {
		return err
	}
	if response.CacheId <= 0 || response.Message != nil {
		return errors.New("invalid control stream cache")
	}
	s.cacheID = response.CacheId
	return nil
}

func (s *controlStream) read(id int64) (*pb.ProxyResponse, error) {
	for {
		frame, err := s.rpc.Recv()
		if err != nil {
			return nil, err
		}
		if frame.Id == 0 && frame.GetHeartbeat() != nil {
			continue
		}
		if frame.Id == 0 && frame.GetMessage() != nil {
			var event pb.NamedCacheResponse
			if frame.GetMessage().UnmarshalTo(&event) == nil && s.cacheID > 0 &&
				event.CacheId == s.cacheID && (event.Type == pb.ResponseType_Truncated || event.Type == pb.ResponseType_Destroyed) {
				return nil, ErrOrderedQueryInvalidated
			}
		}
		if frame.Id != id {
			return nil, errors.New("unexpected cache control response ID")
		}
		if failure := frame.GetError(); failure != nil {
			// Older owners may send a masked diagnostic. Do not classify
			// errors by text or expose a serialized server exception.
			if s.handleError == nil {
				return nil, fmt.Errorf("ordered query failed: %s", failure.Message)
			}
			return nil, proxyRejection("cache request failed: " + failure.Message)
		}
		return frame, nil
	}
}

// exchange stages exactly one message (none for release) and consumes its
// matching terminal before exposing anything to the cursor.
func (s *controlStream) exchange(req *cacheRequest, data, allowZeroID bool) (*pb.NamedCacheResponse, error) {
	if err := s.active(); err != nil {
		return nil, err
	}
	// On send EOF, Recv supplies the actual gRPC status.
	req.mutation.begin()
	if err := s.rpc.Send(&req.ProxyRequest); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	var response pb.NamedCacheResponse
	if data {
		frame, err := s.read(req.Id)
		if err != nil {
			return nil, err
		}
		if msg := frame.GetMessage(); msg == nil || msg.UnmarshalTo(&response) != nil ||
			response.Type != pb.ResponseType_Message || s.cacheID != 0 && response.CacheId != s.cacheID && !(allowZeroID && response.CacheId == 0) {
			return nil, errors.New("unexpected cache control payload or cache ID")
		}
	}
	terminal, err := s.read(req.Id)
	if err != nil {
		if _, rejected := err.(proxyRejection); data && rejected {
			return nil, fmt.Errorf("failure after provisional data: %w", err)
		}
		return nil, err
	}
	if terminal.GetComplete() == nil {
		return nil, errors.New("missing cache control completion")
	}
	return &response, nil
}

func (s *controlStream) request(op *pb.QueryPageRequest) (*anypb.Any, error) {
	payload, err := anypb.New(op)
	if err != nil {
		return nil, err
	}
	var req *cacheRequest
	data := op.GetReleaseQueryId() == nil
	if data && s.builder.session.sessOpts.guardedCache {
		req, err = s.guarded(OperationOrderedPages, payload)
	} else {
		req, err = s.builder.newCacheRequest(&s.cacheID, pb.NamedCacheRequestType_QueryPage, payload)
	}
	if err != nil {
		return nil, err
	}
	response, err := s.exchange(req, data, false)
	if err != nil {
		return nil, err
	}
	return response.Message, nil
}
