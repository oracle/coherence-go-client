/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestOfferResultAndTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		session, err := configuredSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		m, _, _ := queueGeneration(session)
		q, err := GetNamedQueue[int](ctx, session, "one", Queue)
		if err != nil {
			t.Fatal(err)
		}
		reply := &pb.QueueOfferResult{Succeeded: true}
		calls := 0
		m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
			calls++
			var op pb.NamedQueueRequest
			if e := req.GetMessage().UnmarshalTo(&op); e != nil {
				return e
			}
			if calls == 1 {
				var offer pb.OfferRequest
				if op.Type != pb.NamedQueueRequestType_ExtendedOfferTail || op.Message.UnmarshalTo(&offer) != nil || offer.Ttl != 1234 || len(offer.Value) == 0 {
					return errors.New("wrong extended request")
				}
			} else {
				var value wrapperspb.BytesValue
				if op.Type != pb.NamedQueueRequestType_OfferTail || op.Message.UnmarshalTo(&value) != nil || len(value.Value) == 0 {
					return errors.New("wrong default request")
				}
			}
			data, _ := anypb.New(reply)
			m.processResponse(req.Id, &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: op.GetQueueId(), Type: pb.NamedQueueResponseType_Message, Message: data}})
			m.processResponse(req.Id, &responseMessage{complete: true})
			return nil
		}}
		if index, e := Append(ctx, q, 0, 1234*time.Millisecond); e != nil || index != 0 {
			t.Fatal(index, e)
		}
		reply.Index = 1<<53 + 1
		if index, e := Append(ctx, q, 0, 0); e != nil || index != reply.Index {
			t.Fatal(index, e)
		}
		reply.Index = math.MinInt64
		if e := q.OfferTail(ctx, 0); !errors.Is(e, ErrQueueFailedOffer) {
			t.Fatal(e)
		}
		reply.Succeeded = false
		reply.Index = 0
		if e := q.OfferTail(ctx, 0); !errors.Is(e, ErrQueueFailedOffer) {
			t.Fatal(e)
		}
		m.serverVersion = "14.1.2.0.10"
		if _, e := Append(ctx, q, 0, QueueExpiryNever); !errors.Is(e, ErrQueueExpiryUnsupported) {
			t.Fatal(e)
		}
		synctest.Wait()
		if calls != 4 {
			t.Fatalf("unexpected dispatch count %d", calls)
		}
	})
}
