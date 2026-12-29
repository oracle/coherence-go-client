/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func receivePosition(offset int32) *topics.TopicPosition {
	a, _ := anypb.New(&topics.PagedPosition{Page: 1<<53 + 1, Offset: offset})
	return &topics.TopicPosition{Position: a}
}

func TestSubscriberCommitsPerChannel(t *testing.T) {
	for _, mode := range []string{"manual", "auto", "lost", "rejected", "empty", "missing", "decode", "mismatch", "unknown", "server"} {
		t.Run(mode, func(t *testing.T) {
			stream, _ := newTopicStream(t)
			_, sub := stream.children()
			m := stream.manager
			sub.options = &subscriber.Options{AutoCommit: mode != "manual", MaxMessages: 4}
			sub.valueSerializer = sessionSerializer[int](sub.session)
			var commits []int32
			reads := 0
			serve := func(id int64, r proto.Message) {
				a, _ := anypb.New(r)
				m.processResponse(id, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: a}})
				stream.complete(id)
			}
			m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
				var op topics.TopicServiceRequest
				if err := req.GetMessage().UnmarshalTo(&op); err != nil {
					return err
				}
				switch op.Type {
				case topics.TopicServiceRequestType_SimpleReceive:
					reads++
					r := &topics.SimpleReceiveResponse{}
					for i, ch := range []int32{2, 5, 2, 7} {
						r.Values = append(r.Values, &topics.TopicElement{Channel: ch, Position: receivePosition(int32(i)), Value: []byte{21, '0'}})
					}
					switch mode {
					case "empty":
						r.Values = nil
					case "missing":
						r.Values[3].Position = nil
					case "decode":
						r.Values[3].Value = []byte{21, '['}
					case "unknown":
						r.Status = 99
					}
					serve(req.Id, r)
				case topics.TopicServiceRequestType_CommitPosition:
					var pos topics.ChannelAndPosition
					if err := op.Message.UnmarshalTo(&pos); err != nil {
						return err
					}
					commits = append(commits, pos.Channel)
					if !proto.Equal(pos.Position, receivePosition(map[int32]int32{2: 2, 5: 1, 7: 3}[pos.Channel])) {
						return errors.New("wrong position")
					}
					reply := &topics.CommitResponse{Channel: pos.Channel, Position: pos.Position}
					if pos.Channel == 5 {
						switch mode {
						case "lost":
							reply.Status = topics.CommitResponseStatus_Unowned
						case "rejected":
							reply.Status = topics.CommitResponseStatus_Rejected
							reply.Error = &pb.ErrorMessage{Message: "denied"}
						case "mismatch":
							reply.Position = receivePosition(188)
						case "server":
							reason := "server failure"
							m.processResponse(req.Id, &responseMessage{err: &reason})
							return nil
						}
					}
					serve(req.Id, reply)
				default:
					return errors.New("unexpected subscriber operation")
				}
				return nil
			}}
			ctx := t.Context()
			if rows, err := sub.Peek(ctx); rows != nil || !errors.Is(err, ErrPeekUnsupported) || reads != 0 || len(commits) != 0 {
				t.Fatal("peek consumed or committed")
			}
			rows, err := sub.Receive(ctx)
			if reads != 1 {
				t.Fatal("receive replayed")
			}
			switch mode {
			case "manual":
				if err != nil || len(rows) != 4 || len(commits) != 0 {
					t.Fatal(err)
				}
				if _, e := sub.Commit(ctx, 2, rows[2].Position); e != nil || !slices.Equal(commits, []int32{2}) {
					t.Fatal(e)
				}
			case "empty":
				if err != nil || len(rows) != 0 || len(commits) != 0 {
					t.Fatal(err)
				}
			case "auto":
				if err != nil || len(rows) != 4 || !slices.Equal(commits, []int32{2, 5, 7}) {
					t.Fatal(rows, err, commits)
				}
			case "missing", "decode", "unknown":
				if err == nil || len(rows) != 0 || len(commits) != 0 {
					t.Fatal("committed incomplete batch")
				}
			default:
				var partial *subscriber.AutoCommitError
				if !errors.As(err, &partial) || len(rows) != 4 || partial.Channel != 5 || !slices.Equal(partial.Confirmed, []int32{2}) || !slices.Equal(commits, []int32{2, 5}) {
					t.Fatal(commits, err)
				}
				if mode == "lost" && !errors.Is(err, ErrCommitUnowned) || mode == "rejected" && (!errors.Is(err, ErrCommitRejected) || !strings.Contains(err.Error(), "denied")) || mode == "server" && !strings.Contains(err.Error(), "server failure") {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestSubscriberCloseAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, _ := newTopicStream(t)
		_, sub := stream.children()
		m := stream.manager
		sub.options = &subscriber.Options{AutoCommit: true, MaxMessages: 1}
		sub.valueSerializer = sessionSerializer[int](sub.session)
		reads := make(chan int64, 2)
		m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
			var op topics.TopicServiceRequest
			if err := req.GetMessage().UnmarshalTo(&op); err != nil {
				return err
			}
			switch op.Type {
			case topics.TopicServiceRequestType_SimpleReceive:
				reads <- req.Id
			case topics.TopicServiceRequestType_DestroySubscriber:
				stream.complete(req.Id)
			default:
				return errors.New("unexpected subscriber op")
			}
			return nil
		}}
		receive := func(ctx context.Context) <-chan error {
			return runListenerOp(func() error { _, err := sub.Receive(ctx); return err })
		}
		ctx, cancel := context.WithCancel(t.Context())
		first := receive(ctx)
		old := <-reads
		second := receive(t.Context())
		synctest.Wait()
		if len(reads) > 0 {
			t.Fatal("concurrent read passed pending batch")
		}
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		id := <-reads
		if err := sub.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		payload, _ := anypb.New(&topics.SimpleReceiveResponse{Values: []*topics.TopicElement{{Channel: 1, Position: receivePosition(1), Value: []byte{21, '1'}}}})
		for _, requestID := range []int64{old, id} {
			m.processResponse(requestID, &responseMessage{namedTopicResponse: &topics.TopicServiceResponse{Message: payload}})
			stream.complete(requestID)
		}
		if err := <-second; !errors.Is(err, ErrSubscriberClosed) {
			t.Fatal(err)
		}
		if _, err := sub.Peek(t.Context()); !errors.Is(err, ErrSubscriberClosed) {
			t.Fatal(err)
		}
		stream.checkClean(t)
	})
}
