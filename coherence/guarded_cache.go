/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// ErrCapabilityInvalidated marks a change of the cache or its connection
// while discovering or using the effective contract.
var ErrCapabilityInvalidated = errors.New("cache capability binding invalidated")

// Share the cursor lifetime fence. An observed gap, truncate or local
// retirement invalidates all in-flight observations, including a blocked Recv.
func (bc *baseClient[K, V]) control(parent context.Context) (*controlStream, func()) {
	life, drop := bc.pages.bind()
	ctx, cancel := context.WithCancelCause(parent)
	stop := context.AfterFunc(life, func() { cancel(ErrCapabilityInvalidated) })
	return &controlStream{ctx: ctx, cancel: cancel, lifetime: life, handleError: bc.handleError}, func() { stop(); drop(nil); cancel(nil) }
}

func (s *controlStream) active() error {
	if s.handleError != nil {
		if err := s.handleError(); err != nil {
			return err
		}
		if s.lifetime.Err() != nil {
			return ErrCapabilityInvalidated
		}
	}
	return context.Cause(s.ctx)
}

func (s *controlStream) failure(err error) error {
	if e := s.active(); e != nil {
		return e
	}
	if errors.Is(err, ErrOrderedQueryInvalidated) {
		return ErrCapabilityInvalidated
	}
	return err
}

// Keep the deployment allowlist independent of the owner evidence. A
// dedicated stream can be served by a different proxy on the same ClientConn.
func (bc *baseClient[K, V]) executeGuarded(ctx context.Context, op CacheOperation, message proto.Message, data, mutation bool) ([]byte, error) {
	payload, err := anypb.New(message)
	if err != nil {
		return nil, err
	}
	s, closeStream := bc.control(ctx)
	defer closeStream()
	if err = s.open(bc.session, bc.name, 4); err != nil {
		return nil, s.failure(err)
	}
	if s.info.ProtocolVersion == 4 {
		switch op {
		case OperationBulkExpiry:
			err = s.info.checkExpiry(pb.NamedCacheRequestType_PutAll)
		case OperationConditionalExpiry:
			err = s.info.checkExpiry(pb.NamedCacheRequestType_PutIfAbsent)
		}
		if err != nil {
			return nil, err
		}
	}
	req, err := s.guarded(op, payload)
	if err != nil {
		return nil, s.failure(err)
	}
	if mutation {
		req.mutation = &mutationDispatch{}
	}
	response, err := s.exchange(req, data, true)
	if err != nil {
		if _, rejected := err.(proxyRejection); rejected {
			return nil, err
		}
		return nil, req.mutation.finish(s.failure(err))
	}
	if !data {
		return nil, nil
	}
	if response.Message == nil {
		return nil, req.mutation.finish(errors.New("missing guarded response payload"))
	}
	value, err := unwrapBytes(response.Message)
	if err != nil {
		return nil, req.mutation.finish(err)
	}
	if !mutation {
		if err = s.active(); err != nil {
			return nil, err
		}
	}
	return *value, nil
}
