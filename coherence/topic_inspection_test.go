/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestTopicInspection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, topic := newTopicStream(t)
		_, sub := stream.children()
		ctx := t.Context()
		m := stream.manager
		calls := 0
		m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
			calls++
			var op topics.TopicServiceRequest
			if err := req.GetMessage().UnmarshalTo(&op); err != nil {
				return err
			}
			var v proto.Message
			switch op.Type {
			case topics.TopicServiceRequestType_GetSubscriberGroups, topics.TopicServiceRequestType_GetChannelCount:
				var name wrapperspb.StringValue
				if op.GetProxyId() != 0 || op.Message.UnmarshalTo(&name) != nil || name.Value != "orders" {
					return errors.New("bad service route")
				}
				v = wrapperspb.Int32(17)
				if op.Type == topics.TopicServiceRequestType_GetSubscriberGroups {
					v = &pb.CollectionOfStringValues{Values: []string{"my-group"}}
				}
			case topics.TopicServiceRequestType_GetRemainingMessages:
				var args topics.GetRemainingMessagesRequest
				if op.GetProxyId() != stream.proxyID || op.Message.UnmarshalTo(&args) != nil || args.SubscriberGroup != "my-group" || len(args.Channels) != 1 || args.Channels[0] != 5 {
					return errors.New("bad topic route")
				}
				v = wrapperspb.Int32(0)
			case topics.TopicServiceRequestType_GetOwnedChannels:
				if op.GetProxyId() != sub.proxyID {
					return errors.New("bad subscriber route")
				}
				v = &pb.CollectionOfInt32{Values: []int32{1, 1}}
			case topics.TopicServiceRequestType_SeekSubscriber:
				v = &topics.SeekResponse{}
			default:
				return errors.New("unexpected request")
			}
			data, _ := anypb.New(v)
			m.processResponse(req.Id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: data}})
			stream.complete(req.Id)
			return nil
		}}
		if n, e := ChannelCount(ctx, topic); n != 17 || e != nil {
			t.Fatal(n, e)
		}
		if groups, e := SubscriberGroups(ctx, topic); e != nil || len(groups) != 1 || groups[0] != "my-group" {
			t.Fatal(groups, e)
		}
		if n, e := RemainingMessages(ctx, topic, "my-group", 5); n != 0 || e != nil {
			t.Fatal(n, e)
		}
		if _, e := OwnedChannels(ctx, sub); e == nil {
			t.Fatal("duplicate ownership")
		}
		if _, e := Seek(ctx, sub, 1, receivePosition(2)); e == nil {
			t.Fatal("missing position")
		}
		if _, e := RemainingMessages(ctx, topic, "", 1); e == nil {
			t.Fatal("missing group")
		}
		if _, e := RemainingMessages(ctx, topic, "g", 1, 1); e == nil {
			t.Fatal("repeated channel")
		}
		if _, e := SubscriberHeads(ctx, sub, -1); e == nil {
			t.Fatal("invalid channel")
		}
		if _, e := IsPositionCommitted(ctx, sub, 0, nil); e == nil {
			t.Fatal("missing position")
		}
		if _, e := Seek(ctx, sub, -1, receivePosition(1)); e == nil {
			t.Fatal("invalid seek")
		}
		synctest.Wait()
		if calls != 5 {
			t.Fatal(calls)
		}
		stream.checkClean(t)
	})
}

func TestReceiveWait(t *testing.T) {
	for _, fail := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			stream, _ := newTopicStream(t)
			_, sub := stream.children()
			sub.options = &subscriber.Options{MaxMessages: 1}
			calls := 0
			stream.manager.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
				calls++
				if calls == 2 && fail {
					reason := "lost ownership"
					stream.manager.processResponse(req.Id, &responseMessage{err: &reason})
					return nil
				}
				data, _ := anypb.New(&topics.SimpleReceiveResponse{})
				stream.manager.processResponse(req.Id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: data}})
				stream.complete(req.Id)
				return nil
			}}
			start := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Millisecond)
			defer cancel()
			rows, err := ReceiveWait(ctx, sub)
			synctest.Wait()
			if len(rows) > 0 || err == nil {
				t.Fatalf("%v %v", rows, err)
			}
			if fail {
				if calls != 2 || err.Error() != "lost ownership" {
					t.Fatalf("%d %v", calls, err)
				}
			} else if calls != 3 || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 35*time.Millisecond {
				t.Fatalf("%d %v %s", calls, err, time.Since(start))
			}
			stream.checkClean(t)
		})
	}
}

func TestExtendSeekProfile(t *testing.T) {
	ctx := t.Context()
	if _, err := configuredSession(ctx, WithFormat("pof"), WithPOFMessaging(), WithVerifiedExtendSeek()); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("gRPC seek option: %v", err)
	}
	if _, err := configuredSession(ctx, WithTransport(TransportExtend), WithFormat("pof"), WithVerifiedExtendSeek()); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("missing POF messaging: %v", err)
	}
	position := func(msg proto.Message) *topics.TopicPosition {
		a, err := anypb.New(msg)
		if err != nil {
			t.Fatal(err)
		}
		return &topics.TopicPosition{Position: a}
	}
	boundary := position(&topics.PagedPosition{Page: 1 << 56, Offset: -1})
	if p, err := nativePosition(boundary, true); err != nil || !proto.Equal(apiPosition(p), boundary) {
		t.Fatalf("seek boundary: %v, %v", p, err)
	}
	if _, err := nativePosition(boundary, false); err == nil {
		t.Fatal("accepted a boundary for commit")
	}
	unknown := proto.Clone(boundary).(*topics.TopicPosition)
	unknown.Position.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	for _, bad := range []*topics.TopicPosition{nil, unknown, position(wrapperspb.Int64(0)), position(&topics.PagedPosition{Page: -1}), position(&topics.PagedPosition{Offset: -2})} {
		if _, err := nativePosition(bad, true); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
