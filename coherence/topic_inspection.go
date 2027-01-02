/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ChannelCount returns a fresh server count for this named topic.
func ChannelCount[V any](ctx context.Context, topic NamedTopic[V]) (int32, error) {
	var result wrapperspb.Int32Value
	if err := topicInfo(ctx, topic, topics.TopicServiceRequestType_GetChannelCount, nil, &result); err != nil {
		return 0, err
	}
	if result.Value <= 0 {
		return 0, errors.New("invalid topic channel count")
	}
	return result.Value, nil
}

// SubscriberGroups lists the durable subscriber groups for a topic.
func SubscriberGroups[V any](ctx context.Context, topic NamedTopic[V]) ([]string, error) {
	var result pb.CollectionOfStringValues
	err := topicInfo(ctx, topic, topics.TopicServiceRequestType_GetSubscriberGroups, nil, &result)
	return result.Values, err
}

// RemainingMessages returns the number of uncommitted messages in a durable
// group across the selected channels, or all channels if none were supplied.
func RemainingMessages[V any](ctx context.Context, topic NamedTopic[V], group string, channels ...int32) (int32, error) {
	if group == "" {
		return 0, errors.New("missing subscriber group")
	}
	if err := validateChannels(channels); err != nil {
		return 0, err
	}
	var result wrapperspb.Int32Value
	request := &topics.GetRemainingMessagesRequest{SubscriberGroup: group, Channels: channels}
	if err := topicInfo(ctx, topic, topics.TopicServiceRequestType_GetRemainingMessages, request, &result); err != nil {
		return 0, err
	}
	if result.Value < 0 {
		return 0, errors.New("invalid remaining count")
	}
	return result.Value, nil
}

func validateChannels(channels []int32) error {
	seen := make(map[int32]bool, len(channels))
	for _, ch := range channels {
		if ch < 0 || seen[ch] {
			return fmt.Errorf("invalid or repeated channel %d", ch)
		}
		seen[ch] = true
	}
	return nil
}

func topicInfo[V any](ctx context.Context, topic NamedTopic[V], op topics.TopicServiceRequestType, request, reply proto.Message) error {
	t, ok := topic.(*namedTopic[V])
	if !ok || t == nil || !t.active() {
		return ErrTopicDestroyedOrReleased
	}
	if t.native != nil {
		ctx, cancel := t.session.messagingContext(ctx)
		defer cancel()
		return t.extendInfo(ctx, op, request, reply)
	}
	// Channel count and group listing belong to the service. Remaining
	// messages needs the named topic proxy even if its request has a name.
	id := t.topicID
	if request == nil {
		id = 0
		request = wrapperspb.String(t.name)
	}
	return t.manager.topicResult(ctx, id, op, request, reply)
}

func (m *streamManagerV1) topicResult(ctx context.Context, id int32, op topics.TopicServiceRequestType, request, reply proto.Message) error {
	var payload *anypb.Any
	var err error
	if request != nil {
		payload, err = anypb.New(request)
		if err != nil {
			return err
		}
	}
	req, err := m.newWrapperProxyPublisherRequest(id, op, payload)
	if err != nil {
		return err
	}
	result, err := m.messagingValue(ctx, req, nil)
	if err != nil {
		return err
	}
	return result.UnmarshalTo(reply)
}

func subscriberInfo[V any](ctx context.Context, sub Subscriber[V], op topics.TopicServiceRequestType, request, reply proto.Message) error {
	s, ok := sub.(*topicSubscriber[V])
	if !ok || s == nil || s.isClosed() {
		return ErrSubscriberClosed
	}
	if s.native != nil {
		ctx, cancel := s.session.messagingContext(ctx)
		defer cancel()
		return s.extendInfo(ctx, op, request, reply)
	}
	return s.manager.topicResult(ctx, s.proxyID, op, request, reply)
}

// OwnedChannels snapshots the channels currently allocated to this subscriber.
// Group membership can change immediately after this call.
func OwnedChannels[V any](ctx context.Context, sub Subscriber[V]) ([]int32, error) {
	var result pb.CollectionOfInt32
	if err := subscriberInfo(ctx, sub, topics.TopicServiceRequestType_GetOwnedChannels, nil, &result); err != nil {
		return nil, err
	}
	if err := validateChannels(result.Values); err != nil {
		return nil, err
	}
	return result.Values, nil
}

// SubscriberHeartbeat sends a synchronous heartbeat on the subscriber proxy.
func SubscriberHeartbeat[V any](ctx context.Context, sub Subscriber[V]) error {
	return subscriberInfo(ctx, sub, topics.TopicServiceRequestType_SubscriberHeartbeat, wrapperspb.Bool(false), &emptypb.Empty{})
}

// SubscriberHeads returns channel head positions. On Extend these are the
// boundaries before the first retained pages (offset -1). Omitting channels
// selects all owned channels. Empty channels have no entry in the result.
func SubscriberHeads[V any](ctx context.Context, sub Subscriber[V], channels ...int32) (map[int32]*topics.TopicPosition, error) {
	if err := validateChannels(channels); err != nil {
		return nil, err
	}
	return subscriberPositions(ctx, sub, topics.TopicServiceRequestType_GetSubscriberHeads, &pb.CollectionOfInt32{Values: channels})
}

// LastCommitted returns the last committed positions reported for this subscriber.
func LastCommitted[V any](ctx context.Context, sub Subscriber[V]) (map[int32]*topics.TopicPosition, error) {
	return subscriberPositions(ctx, sub, topics.TopicServiceRequestType_GetLastCommited, nil)
}

func subscriberPositions[V any](ctx context.Context, sub Subscriber[V], op topics.TopicServiceRequestType, request proto.Message) (map[int32]*topics.TopicPosition, error) {
	var result topics.MapOfChannelAndPosition
	if err := subscriberInfo(ctx, sub, op, request, &result); err != nil {
		return nil, err
	}
	for ch, p := range result.Positions {
		if !validTopicPosition(ch, p) {
			return nil, errors.New("invalid subscriber position")
		}
	}
	return result.Positions, nil
}

func validTopicPosition(channel int32, p *topics.TopicPosition) bool {
	return channel >= 0 && p.GetPosition().GetTypeUrl() != ""
}

// IsPositionCommitted checks the given channel and position on the server.
func IsPositionCommitted[V any](ctx context.Context, sub Subscriber[V], channel int32, pos *topics.TopicPosition) (bool, error) {
	if !validTopicPosition(channel, pos) {
		return false, errors.New("invalid channel or position")
	}
	var result wrapperspb.BoolValue
	err := subscriberInfo(ctx, sub, topics.TopicServiceRequestType_IsPositionCommitted, &topics.ChannelAndPosition{Channel: channel, Position: pos}, &result)
	return result.Value, err
}

// Seek moves this subscriber on one channel. The server may clamp the
// position to the available range. Inspect the returned head and actual
// position. The operation is serialized with receives and is never replayed.
// Moving backwards can roll back durable group progress. Extend requires
// WithVerifiedExtendSeek and invalidates prior deliveries on that channel.
func Seek[V any](ctx context.Context, sub Subscriber[V], channel int32, pos *topics.TopicPosition) (*topics.SeekedPositions, error) {
	if !validTopicPosition(channel, pos) {
		return nil, errors.New("invalid channel or position")
	}
	s, ok := sub.(*topicSubscriber[V])
	if !ok || s == nil {
		return nil, ErrSubscriberClosed
	}
	ctx, cancel := s.session.messagingContext(ctx)
	defer cancel()
	leave, err := s.receives.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if s.native != nil {
		if s.isClosed() {
			return nil, ErrSubscriberClosed
		}
		if !s.session.sessOpts.verifiedExtendSeek {
			return nil, fmt.Errorf("%w: position seek requires WithVerifiedExtendSeek", ErrUnsupportedOperation)
		}
		v, e := nativePosition(pos, true)
		if e != nil {
			return nil, e
		}
		h, a, e := s.native.Seek(ctx, channel, v)
		if e != nil {
			return nil, topicError(e)
		}
		return &topics.SeekedPositions{Head: apiPosition(h), SeekedTo: apiPosition(a)}, nil
	}
	var result topics.SeekResponse
	req := &topics.SeekRequest{Positions: &topics.SeekRequest_ByPosition{ByPosition: &topics.MapOfChannelAndPosition{Positions: map[int32]*topics.TopicPosition{channel: pos}}}}
	if err = subscriberInfo(ctx, sub, topics.TopicServiceRequestType_SeekSubscriber, req, &result); err != nil {
		return nil, err
	}
	pair := result.Positions[channel]
	if len(result.Positions) != 1 || !validTopicPosition(channel, pair.GetHead()) || !validTopicPosition(channel, pair.GetSeekedTo()) {
		return nil, errors.New("invalid seek response")
	}
	return pair, nil
}

// ReceiveWait waits under one request deadline. Only a confirmed empty
// response permits another receive. Any error ends the call immediately.
func ReceiveWait[V any](ctx context.Context, sub Subscriber[V]) ([]*subscriber.ReceiveResponse[V], error) {
	s, ok := sub.(*topicSubscriber[V])
	if !ok || s == nil {
		return nil, ErrSubscriberClosed
	}
	ctx, cancel := s.session.messagingContext(ctx)
	defer cancel()
	for delay := 10 * time.Millisecond; ; delay = min(250*time.Millisecond, 2*delay) {
		rows, err := s.Receive(ctx)
		if err != nil || len(rows) > 0 {
			return rows, err
		}
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-time.After(delay):
		}
	}
}
