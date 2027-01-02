/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"

	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type NamedQueueType int

func (m *streamManagerV1) genericQueueRequest(ctx context.Context, kind pb1.NamedQueueRequestType, id int32) error {
	req, err := m.newWrapperProxyQueueRequest(&id, kind, nil)
	if err != nil {
		return err
	}
	_, err = m.messagingCall(ctx, req, replyAck, &mutationDispatch{})
	return err
}

func (m *streamManagerV1) queueValue(ctx context.Context, kind pb1.NamedQueueRequestType, id int32, value *anypb.Any) (*anypb.Any, error) {
	req, err := m.newWrapperProxyQueueRequest(&id, kind, value)
	if err != nil {
		return nil, err
	}
	var mutation *mutationDispatch
	switch kind {
	case pb1.NamedQueueRequestType_PollHead, pb1.NamedQueueRequestType_PollTail,
		pb1.NamedQueueRequestType_OfferHead, pb1.NamedQueueRequestType_OfferTail,
		pb1.NamedQueueRequestType_ExtendedOfferHead, pb1.NamedQueueRequestType_ExtendedOfferTail:
		mutation = &mutationDispatch{}
	}
	return m.messagingValue(ctx, req, mutation)
}

func (m *streamManagerV1) sizeQueue(ctx context.Context, id int32) (int32, error) {
	result, err := m.queueValue(ctx, pb1.NamedQueueRequestType_Size, id, nil)
	if err != nil {
		return 0, err
	}
	size := &wrapperspb.Int32Value{}
	if err = result.UnmarshalTo(size); err != nil {
		return 0, getUnmarshallError("sizeResponse", err)
	}
	return size.Value, nil
}

func (m *streamManagerV1) genericBoolValueQueue(ctx context.Context, kind pb1.NamedQueueRequestType, id int32) (bool, error) {
	result, err := m.queueValue(ctx, kind, id, nil)
	if err != nil {
		return false, err
	}
	return unwrapBool(result)
}
