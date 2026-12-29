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

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Deliberately reuse the numeric queue IDs on two different subchannels.
func queueGeneration(s *Session) (*streamManagerV1, context.Context, <-chan int64) {
	lifetime, cancel := context.WithCancel(context.Background())
	sizes := make(chan int64, 1)
	wire := &messagingWire{}
	m := &streamManagerV1{session: s, proxyProtocol: queueServiceProtocol,
		requests:    make(map[int64]proxyRequestChannel),
		eventStream: &eventStreamV1{listenerStream: newListenerStream(), grpcStream: wire, cancel: cancel}}
	var id int32
	wire.send = func(r *pb.ProxyRequest) error {
		var op pb.NamedQueueRequest
		if err := r.GetMessage().UnmarshalTo(&op); err != nil {
			return err
		}
		switch op.Type {
		case pb.NamedQueueRequestType_EnsureQueue:
			id++
			m.processResponse(r.Id, &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: id}})
			m.processResponse(r.Id, &responseMessage{complete: true})
		case pb.NamedQueueRequestType_Size:
			sizes <- r.Id
		default:
			return errors.New("unexpected queue operation")
		}
		return nil
	}
	s.clientMutex.Lock()
	s.v1StreamManagerQueue = m
	s.clientMutex.Unlock()
	return m, lifetime, sizes
}

func TestQueueGenerationIsolation(t *testing.T) {
	for _, mode := range []string{"pending", "stream loss", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				s, err := configuredSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
				acquire := func(name string) NamedQueue[int] {
					q, e := GetNamedQueue[int](ctx, s, name, Queue)
					if e != nil {
						t.Fatal(e)
					}
					return q
				}
				first, life, calls := queueGeneration(s)
				old, other := acquire("a"), acquire("b")
				// A sibling request started on the original service is still pending
				// when the remote destroy and new acquisition take place.
				result := runListenerOp(func() error {
					n, e := other.Size(ctx)
					if e == nil && n != 3 {
						return errors.New("wrong sibling response")
					}
					return e
				})
				id := <-calls
				destroyed := &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: 1, Type: pb.NamedQueueResponseType_Destroyed}}
				first.processResponse(0, destroyed)
				if s.v1StreamManagerQueue != nil || acquire("b") != other || life.Err() != nil {
					t.Fatal("did not isolate sibling")
				}
				if _, e := old.Size(ctx); !errors.Is(e, ErrQueueDestroyedOrReleased) {
					t.Fatal(e)
				}
				second, nextLife, _ := queueGeneration(s)
				replacement := acquire("a")
				first.processResponse(0, destroyed)
				old.Release()
				if acquire("a") != replacement || replacement == old || nextLife.Err() != nil {
					t.Fatal("stale event affected replacement")
				}
				switch mode {
				case "pending":
					other.Release()
					if life.Err() != nil {
						t.Fatal("dropped pending call")
					}
					a, _ := anypb.New(wrapperspb.Int32(3))
					first.processResponse(id, &responseMessage{namedQueueResponse: &pb.NamedQueueResponse{QueueId: 2, Message: a}})
					first.processResponse(id, &responseMessage{complete: true})
					if err = <-result; err != nil {
						t.Fatal(err)
					}
					if life.Err() == nil {
						t.Fatal("drained service retained")
					}
				case "stream loss":
					first.eventStream.cancel()
					close(first.eventStream.done)
					first.retireMessaging()
					if err = <-result; !errors.Is(err, ErrMessagingDisconnected) {
						t.Fatal(err)
					}
					if _, err = other.Size(ctx); !errors.Is(err, ErrQueueDestroyedOrReleased) {
						t.Fatal(err)
					}
				case "shutdown":
					s.closed.Store(true)
					s.closeMessaging()
					close(first.eventStream.done)
					if err = <-result; !errors.Is(err, ErrClosed) {
						t.Fatal(err)
					}
					if len(s.queues) != 0 || len(s.drainingQueues) != 0 || life.Err() == nil || nextLife.Err() == nil {
						t.Fatal("shutdown leaked service")
					}
					return
				}
				first.retireMessaging()
				if len(s.drainingQueues) != 0 || s.v1StreamManagerQueue != second || acquire("a") != replacement {
					t.Fatal("late retirement lost the new generation")
				}
				s.closeMessaging()
			})
		})
	}
}
