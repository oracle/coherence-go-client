/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func published(offset int32) *topics.PublishedValueStatus {
	a, _ := anypb.New(&topics.PagedPosition{Page: 1<<53 + 1, Offset: offset})
	return &topics.PublishedValueStatus{State: &topics.PublishedValueStatus_Position{Position: &topics.TopicPosition{Position: a}}}
}

func TestPublishResults(t *testing.T) {
	type row = topics.PublishedValueStatus
	denied := &row{State: &topics.PublishedValueStatus_Error{Error: &pb.ErrorMessage{Message: "denied"}}}
	for _, tc := range []struct {
		name     string
		status   topics.PublishStatus
		accepted int32
		rows     []*row
		want     error
	}{
		{"accepted", 0, 2, []*row{published(0), published(1)}, nil},
		{"full", topics.PublishStatus_TopicFull, 0, nil, ErrTopicFull},
		{"partial", topics.PublishStatus_TopicFull, 1, []*row{published(0)}, ErrTopicFull},
		{"extra error slot", topics.PublishStatus_TopicFull, 1, []*row{published(0), denied}, ErrInvalidPublishResult},
		{"unknown", 7, 0, nil, ErrInvalidPublishResult},
		{"negative", 0, -1, nil, ErrInvalidPublishResult},
		{"too many", 0, 3, nil, ErrInvalidPublishResult},
		{"missing", 0, 1, []*row{published(0)}, ErrInvalidPublishResult},
		{"extra", 0, 2, []*row{published(0), published(1), denied}, ErrInvalidPublishResult},
		{"nil", 0, 2, []*row{nil, published(1)}, ErrInvalidPublishResult},
		{"invalid", 0, 2, []*row{published(-1), published(1)}, ErrInvalidPublishResult},
		{"count", 0, 1, []*row{published(0), published(1)}, ErrInvalidPublishResult},
		{"missing full slot", topics.PublishStatus_TopicFull, 2, []*row{published(0)}, ErrInvalidPublishResult},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &topics.PublishResult{Channel: 4, RemainingCapacity: 7, AcceptedCount: tc.accepted, Status: tc.status, ValueStatus: tc.rows}
			statuses, err := publishResults(4, 2, result)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.want == ErrInvalidPublishResult {
				return
			}
			if len(statuses) != 2 {
				t.Fatal(statuses)
			}
			for i, status := range statuses {
				if i >= int(tc.accepted) {
					if status != nil {
						t.Fatal("unaccepted value has a position")
					}
				} else if status == nil || status.PublishedChannel != 4 || status.RemainingCapacity != 7 || status.Position != tc.rows[i].GetPosition() {
					t.Fatalf("lost position %d", i)
				}
			}
		})
	}
	if _, err := publishResults(1, 1, &topics.PublishResult{Channel: 2, AcceptedCount: 1, ValueStatus: []*row{published(0)}}); !errors.Is(err, ErrInvalidPublishResult) {
		t.Fatal(err)
	}
}

// TopicHelper.toProtobufPublishResult on CE 15.1.1, 26.1, 26.10 and 27.01.
// Channel 4, acceptedCount 2, an error at index 0 and a position at index 1.
// Only the optional Java exception bytes were removed.
func TestPublishReportedErrors(t *testing.T) {
	const slots = "30073a0a12080a0664656e6965643a470a450a430a34747970652e676f6f676c" +
		"65617069732e636f6d2f636f686572656e63652e746f7069632e76312e5061676564506f736974696f6e120b0881808080808080101003"
	for _, tc := range []struct {
		name, wire string
		submitted  int
		full       bool
	}{
		{"mixed", "08042802" + slots, 2, false},
		{"full prefix", "080418012802" + slots, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := hex.DecodeString(tc.wire)
			if err != nil {
				t.Fatal(err)
			}
			r := &topics.PublishResult{}
			if err = proto.Unmarshal(data, r); err != nil {
				t.Fatal(err)
			}
			got, err := publishResults(4, tc.submitted, r)
			if err == nil || !strings.Contains(err.Error(), "publish value 0: denied") ||
				errors.Is(err, ErrInvalidPublishResult) || errors.Is(err, ErrTopicFull) != tc.full {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != tc.submitted || got[0] != nil || got[1] == nil ||
				!proto.Equal(got[1].Position, published(3).GetPosition()) || (tc.full && got[2] != nil) {
				t.Fatalf("mixed results: %v", got)
			}
		})
	}
}

type negativeHash struct{}

func (negativeHash) GetPublishHash() int32 { return -1 }

func TestPublisherNoReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire, _ := newTopicStream(t)
		pub, _ := wire.children()
		pub.options = &publisher.Options{Ordering: negativeHash{}}
		pub.defaultOrderingSeed = -1
		pub.channelCount = 3
		pub.valueSerializer = sessionSerializer[int](pub.session)
		requests := make(chan int64, 4)
		m := wire.manager
		m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
			var op topics.TopicServiceRequest
			if err := req.GetMessage().UnmarshalTo(&op); err != nil {
				return err
			}
			if op.Type == topics.TopicServiceRequestType_DestroyPublisher {
				wire.complete(req.Id)
				return nil
			}
			var publish topics.PublishRequest
			if err := op.Message.UnmarshalTo(&publish); err != nil {
				return err
			}
			if publish.Channel != 2 || len(publish.Values) == 0 {
				return errors.New("wrong channel or empty values")
			}
			requests <- req.Id
			return nil
		}}
		respond := func(id int64, r *topics.PublishResult) {
			payload, _ := anypb.New(r)
			m.processResponse(id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: payload}})
			wire.complete(id)
		}
		ctx := t.Context()
		if _, err := PublishBatch[int](ctx, pub, nil); err == nil {
			t.Fatal("empty batch accepted")
		}
		result := runListenerOp(func() error {
			statuses, err := PublishBatch(ctx, pub, []int{1, 2})
			if len(statuses) != 2 || statuses[0] == nil || statuses[1] != nil {
				return errors.New("lost partial results")
			}
			return err
		})
		respond(<-requests, &topics.PublishResult{Channel: 2, AcceptedCount: 1, Status: topics.PublishStatus_TopicFull, ValueStatus: []*topics.PublishedValueStatus{published(0)}})
		if err := <-result; !errors.Is(err, ErrTopicFull) {
			t.Fatal(err)
		}
		publish := func(c context.Context) <-chan error {
			return runListenerOp(func() error { _, err := pub.Publish(c, 3); return err })
		}
		blocked := publish(ctx)
		respond(<-requests, &topics.PublishResult{Channel: 2, Status: topics.PublishStatus_TopicFull})
		if err := <-blocked; !errors.Is(err, ErrTopicFull) {
			t.Fatal(err)
		}
		pending, cancel := context.WithCancel(ctx)
		abandoned := publish(pending)
		old := <-requests
		cancel()
		if err := <-abandoned; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		last := publish(ctx)
		id := <-requests
		if err := pub.Close(ctx); err != nil {
			t.Fatal(err)
		}
		success := &topics.PublishResult{Channel: 2, AcceptedCount: 1, ValueStatus: []*topics.PublishedValueStatus{published(1)}}
		respond(old, success)
		synctest.Wait()
		if len(last) != 0 {
			t.Fatal("close or stale reply completed a different publish")
		}
		respond(id, success)
		if err := <-last; err != nil {
			t.Fatal(err)
		}
		if _, err := pub.Publish(ctx, 4); !errors.Is(err, ErrPublisherClosed) || len(requests) != 0 {
			t.Fatal("unexpected retry")
		}
		wire.checkClean(t)
	})
}
