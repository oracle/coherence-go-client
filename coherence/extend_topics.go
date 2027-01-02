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
	"net"
	"slices"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"github.com/oracle/coherence-go-client/v2/coherence/subscribergroup"
	"github.com/oracle/coherence-go-client/v2/coherence/topic"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// WithVerifiedExtendSeek permits position seeks on simple Extend subscribers.
// Use only after verifying replay after both partial and drained reads, and
// durable rollback, on every eligible proxy and storage deployment. NamedTopic
// version 1 alone does not establish these behaviors. Requires WithPOFMessaging.
func WithVerifiedExtendSeek() func(*SessionOptions) {
	return func(o *SessionOptions) { o.verifiedExtendSeek = true }
}

func topicError(err error) error {
	switch {
	case errors.Is(err, extend.ErrTopicsUnavailable):
		return errors.Join(ErrUnsupportedOperation, err)
	case errors.Is(err, extend.ErrNotOwner):
		if errors.Is(err, extend.ErrUncertain) {
			return errors.Join(ErrChannelNotAllocated, err)
		}
		return ErrChannelNotAllocated
	case errors.Is(err, extend.ErrRejectedCommit):
		return ErrCommitRejected
	case errors.Is(err, net.ErrClosed):
		return errors.Join(ErrMessagingDisconnected, err)
	}
	return err
}

// The session topic gate serializes acquisition by name. Each accepted
// native channel has its own connection and lifetime. Proxy IDs alone are
// not unique across those connections.
func extendNamedTopic[V any](ctx context.Context, s *Session, name string, opts *topic.Options) (NamedTopic[V], error) {
	s.clientMutex.Lock()
	existing := s.topics[name]
	if existing != nil {
		bt, ok := existing.(*namedTopic[V])
		if !ok {
			s.clientMutex.Unlock()
			return nil, getExistingError("NamedTopic", name)
		}
		if bt.destroying {
			s.clientMutex.Unlock()
			return nil, ErrTopicDestroyedOrReleased
		}
		if !bt.native.Closed() {
			s.clientMutex.Unlock()
			return bt, nil
		}
		delete(s.topics, name)
	}
	s.clientMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	ch, err := s.extend.Topic(ctx, name, opts.ChannelCount)
	if err != nil {
		return nil, topicError(err)
	}
	bt := &baseTopicsClient[V]{session: s, native: ch, topicID: ch.ID(), name: name, topicOpts: opts, valueSerializer: messageSerializer[V](s)}
	result := &namedTopic[V]{baseTopicsClient: bt}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() {
		ch.Close()
		return nil, ErrClosed
	}
	s.topics[name] = result
	ch.Start(func(event string) {
		switch event {
		case "Destroyed":
			_ = bt.detach(TopicDestroyed)
		case "Closed":
			s.clientMutex.Lock()
			if bt.currentTopic() != nil {
				delete(s.topics, name)
			}
			s.clientMutex.Unlock()
		}
	})
	return result, nil
}

func extendPublisher[V any](ctx context.Context, s *Session, parent *baseTopicsClient[V], name string, opts *publisher.Options) (Publisher[V], error) {
	ch, err := s.extend.Publisher(ctx, name, opts.ChannelCount)
	if err != nil {
		return nil, topicError(err)
	}
	if parent != nil && !parent.active() {
		ch.Close()
		return nil, ErrTopicDestroyedOrReleased
	}
	result := &publisher.EnsurePublisherResult{PublisherID: ch.MemberID, ProxyID: ch.ID(), ChannelCount: ch.ChannelCount}
	p, err := newPublisher[V](s, nil, ch, result, name, opts)
	if err != nil {
		ch.Close()
	}
	return p, err
}

func extendSubscriber[V any](ctx context.Context, s *Session, parent *baseTopicsClient[V], name string, opts *subscriber.Options) (Subscriber[V], error) {
	if opts.MaxMessages < 0 || opts.MaxMessages > publisher.MaxBatchValues {
		return nil, errors.New("invalid subscriber batch size")
	}
	channels := slices.Clone(opts.Channels)
	if err := validateChannels(channels); err != nil {
		return nil, err
	}
	var group string
	if opts.SubscriberGroup != nil {
		group = *opts.SubscriberGroup
		if group == "" {
			return nil, errors.New("empty subscriber group")
		}
	}
	ch, err := s.extend.Subscriber(ctx, name, group, channels)
	if err != nil {
		return nil, topicError(err)
	}
	if parent != nil && !parent.active() {
		ch.Close()
		return nil, ErrTopicDestroyedOrReleased
	}
	result := &subscriber.EnsureSubscriberResult{SubscriberID: ch.MemberID, ProxyID: ch.ID()}
	frozen := *opts
	frozen.Channels = channels
	if group != "" {
		frozen.SubscriberGroup = &group
	}
	sub, err := newSubscriber[V](s, nil, ch, result, name, &frozen)
	if err != nil {
		ch.Close()
	}
	return sub, err
}

func createExtendGroup(ctx context.Context, s *Session, name, group string) error {
	if !s.sessOpts.POFMessaging {
		return ErrUnsupportedOperation
	}
	ch, err := s.extend.Topic(ctx, name, 0)
	if err != nil {
		return topicError(err)
	}
	ch.Start(func(string) {})
	defer ch.Close()
	return topicError(ch.Group(ctx, group, true))
}

func extendGroup(ctx context.Context, s *Session, ch *extend.TopicChannel, group string, create bool, options ...func(*subscribergroup.Options)) error {
	var opts subscribergroup.Options
	for _, o := range options {
		o(&opts)
	}
	if opts.Filter != nil {
		return errPOFSubscription
	}
	ctx, cancel := s.messagingContext(ctx)
	defer cancel()
	return topicError(ch.Group(ctx, group, create))
}

// Use the existing Go position representation at the API boundary. No
// protobuf messages are sent to Extend.
func apiPosition(p extend.Position) *topics.TopicPosition {
	a, _ := anypb.New(&topics.PagedPosition{Page: p.Page, Offset: p.Offset})
	return &topics.TopicPosition{Position: a}
}

func nativePosition(p *topics.TopicPosition, seek bool) (extend.Position, error) {
	var v topics.PagedPosition
	if p.GetPosition() == nil || p.Position.UnmarshalTo(&v) != nil ||
		v.Page < 0 || (v.Offset < 0 && !(seek && v.Offset == -1)) ||
		len(v.ProtoReflect().GetUnknown()) != 0 ||
		seek && (len(p.ProtoReflect().GetUnknown()) != 0 || len(p.Position.ProtoReflect().GetUnknown()) != 0) {
		return extend.Position{}, errors.New("invalid paged topic position")
	}
	return extend.Position{Page: v.Page, Offset: v.Offset}, nil
}

func (tp *topicPublisher[V]) extendPublish(ctx context.Context, ch int32, encoded [][]byte) ([]*publisher.PublishStatus, error) {
	r, err := tp.native.Publish(ctx, ch, encoded)
	if err != nil {
		return nil, topicError(err)
	}
	statuses := make([]*publisher.PublishStatus, len(encoded))
	for i, pos := range r.Positions {
		statuses[i] = &publisher.PublishStatus{PublishedChannel: ch, RemainingCapacity: r.Remaining, Position: apiPosition(pos)}
	}
	switch r.Status {
	case "Success":
		return statuses, nil
	case "TopicFull":
		return statuses, ErrTopicFull
	default:
		return statuses, fmt.Errorf("Extend publish returned %s after %d of %d values", r.Status, len(r.Positions), len(encoded))
	}
}

func (ts *topicSubscriber[V]) extendReceive(ctx context.Context) ([]*topics.TopicElement, error) {
	elements, err := ts.native.Receive(ctx, ts.options.MaxMessages)
	if err != nil {
		return nil, topicError(err)
	}
	result := make([]*topics.TopicElement, len(elements))
	for i, e := range elements {
		result[i] = &topics.TopicElement{Channel: e.Channel, Position: apiPosition(e.Position), Timestamp: timestamppb.New(time.UnixMilli(e.Millis)), Value: e.Value}
	}
	return result, nil
}

func (ts *topicSubscriber[V]) extendCommit(ctx context.Context, ch int32, position *topics.TopicPosition) (*subscriber.CommitResponse, error) {
	p, err := nativePosition(position, false)
	if err != nil {
		return nil, err
	}
	ctx, cancel := ts.session.messagingContext(ctx)
	defer cancel()
	r, err := ts.native.Commit(ctx, ch, p)
	if err != nil {
		return nil, topicError(err)
	}
	switch r.Status {
	case "Committed":
		return &subscriber.CommitResponse{Channel: ch, Position: apiPosition(p), Head: apiPosition(r.Head)}, nil
	case "AlreadyCommitted":
		return nil, ErrAlreadyCommitted
	case "Unowned":
		return nil, ErrCommitUnowned
	case "NothingToCommit":
		return nil, ErrNothingToCommit
	default:
		return nil, ErrCommitRejected
	}
}

func (bt *baseTopicsClient[V]) extendInfo(ctx context.Context, op topics.TopicServiceRequestType, request, reply proto.Message) error {
	var err error
	switch op {
	case topics.TopicServiceRequestType_GetChannelCount:
		reply.(*wrapperspb.Int32Value).Value, err = bt.native.Count(ctx)
	case topics.TopicServiceRequestType_GetSubscriberGroups:
		reply.(*pb.CollectionOfStringValues).Values, err = bt.native.Groups(ctx)
	case topics.TopicServiceRequestType_GetRemainingMessages:
		r := request.(*topics.GetRemainingMessagesRequest)
		reply.(*wrapperspb.Int32Value).Value, err = bt.native.Remaining(ctx, r.SubscriberGroup, r.Channels)
	default:
		return ErrUnsupportedOperation
	}
	return topicError(err)
}

func (ts *topicSubscriber[V]) extendInfo(ctx context.Context, op topics.TopicServiceRequestType, request, reply proto.Message) error {
	var err error
	switch op {
	case topics.TopicServiceRequestType_GetOwnedChannels:
		reply.(*pb.CollectionOfInt32).Values, err = ts.native.Owned(ctx)
	case topics.TopicServiceRequestType_SubscriberHeartbeat:
		err = ts.native.Heartbeat(ctx)
	case topics.TopicServiceRequestType_IsPositionCommitted:
		r := request.(*topics.ChannelAndPosition)
		pos, e := nativePosition(r.Position, false)
		if e != nil {
			return e
		}
		reply.(*wrapperspb.BoolValue).Value, err = ts.native.IsCommitted(ctx, r.Channel, pos)
	case topics.TopicServiceRequestType_GetLastCommited, topics.TopicServiceRequestType_GetSubscriberHeads:
		var positions map[int32]extend.Position
		var e error
		if op == topics.TopicServiceRequestType_GetSubscriberHeads {
			positions, e = ts.native.Heads(ctx, request.(*pb.CollectionOfInt32).Values)
		} else {
			positions, e = ts.native.LastCommitted(ctx)
		}
		if e != nil {
			return topicError(e)
		}
		out := make(map[int32]*topics.TopicPosition, len(positions))
		for ch, pos := range positions {
			out[ch] = apiPosition(pos)
		}
		reply.(*topics.MapOfChannelAndPosition).Positions = out
	default:
		return ErrUnsupportedOperation
	}
	return topicError(err)
}

func (tp *topicPublisher[V]) extendEvent(event string) {
	switch event {
	case "Destroyed":
		tp.generatePublisherLifecycleEvent(tp, PublisherDestroyed)
	case "Connected":
		tp.generatePublisherLifecycleEvent(tp, PublisherConnected)
	case "ChannelsFreed":
		tp.generatePublisherLifecycleEvent(tp, PublisherChannelsFreed)
	case "Closed":
		if tp.detach() {
			tp.generatePublisherLifecycleEvent(tp, PublisherDisconnected)
		}
	}
}
func (ts *topicSubscriber[V]) extendEvent(event string) {
	switch event {
	case "Destroyed":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberDestroyed)
	case "Disconnected":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberDisconnected)
	case "GroupDestroyed":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberGroupDestroyed)
	case "ChannelAllocation":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberChannelAllocation)
	case "ChannelsLost":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberChannelsLost)
	case "ChannelPopulated":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberChannelPopulated)
	case "ChannelHead":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberChannelHead)
	case "Unsubscribed":
		ts.generateSubscriberLifecycleEvent(ts, SubscriberUnsubscribed)
	case "Closed":
		if ts.detach() {
			ts.generateSubscriberLifecycleEvent(ts, SubscriberDisconnected)
		}
	}
}
