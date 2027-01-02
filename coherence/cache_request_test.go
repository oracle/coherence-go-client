/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestCacheCanceledBeforeDispatch(t *testing.T) {
	for _, kind := range []string{"cache", "map"} {
		t.Run(kind, func(t *testing.T) {
			s, calls := newListenerSession(t, "v1", false)
			cache, m := destroyPair(t, s)
			if kind == "cache" {
				m = cache
			}
			canceled, stop := context.WithCancelCause(t.Context())
			stop(errors.New("caller stopped"))
			expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Hour))
			defer cancel()
			for _, ctx := range []context.Context{canceled, expired} {
				check := func(err error) {
					t.Helper()
					if !errors.Is(err, context.Cause(ctx)) || errors.Is(err, ErrUncertainMutation) {
						t.Fatalf("got %v, want %v", err, context.Cause(ctx))
					}
				}
				check(m.Clear(ctx))
				check(m.Truncate(ctx))
				check(m.PutAll(ctx, map[int]string{1: "one"}))
				_, err := m.Put(ctx, 1, "one")
				check(err)
				_, err = m.PutIfAbsent(ctx, 1, "one")
				check(err)
				_, err = m.Replace(ctx, 1, "two")
				check(err)
				_, err = m.ReplaceMapping(ctx, 1, "one", "two")
				check(err)
				_, err = m.Remove(ctx, 1)
				check(err)
				_, err = m.RemoveMapping(ctx, 1, "one")
				check(err)
				_, err = m.Size(ctx)
				check(err)
				_, err = m.Get(ctx, 1)
				check(err)
				_, err = m.ContainsKey(ctx, 1)
				check(err)
				check((<-m.GetAll(ctx, []int{1})).Err)
				_, err = Aggregate(ctx, m, aggregators.Count())
				check(err)
				_, err = Invoke[int, string, any](ctx, m, 1, processors.Touch())
				check(err)
				check((<-InvokeAll[int, string, any](ctx, m, processors.Touch())).Err)
				check(AddIndex(ctx, m, extractors.Identity[string](), true))
				check(RemoveIndex(ctx, m, extractors.Identity[string]()))
				check(m.Destroy(ctx))
			}
			// A subsequent request on the same ordered stream is a barrier.
			next := runListenerOp(func() error { return m.Truncate(t.Context()) })
			call := receiveListener(t, calls)
			if call.request != pb.NamedCacheRequestType_Truncate {
				t.Fatal(call)
			}
			call.send(t, "reject")
			if err := receiveListener(t, next); err == nil || err.Error() != "error: rejected" {
				t.Fatal(err)
			}
			checkNoPendingRequests(t, s)
		})
	}
}

func TestCacheCancellationAndLateReplies(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	cache, sibling := destroyPair(t, s)
	listener, events := recordingListener()
	subscribed := runListenerOp(func() error { return sibling.AddListener(t.Context(), listener) })
	subscription := receiveListener(t, calls)
	subscription.send(t, "ack")
	requireListenerSuccess(t, subscribed)
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	first := runListenerOp(func() error { return cache.Clear(ctx) })
	held := receiveListener(t, calls)
	second := runListenerOp(func() error { return sibling.Truncate(t.Context()) })
	other := receiveListener(t, calls)
	stop(errors.New("abandon clear"))
	if err := receiveListener(t, first); !errors.Is(err, context.Cause(ctx)) || !errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	held.send(t, "intermediate", "ack", "reject")
	subscription.send(t, "alive")
	other.send(t, "intermediate", "unrelated", "reject")
	if err := receiveListener(t, second); err == nil || err.Error() != "error: rejected" {
		t.Fatal(err)
	}
	if got := receiveListener(t, events); got != "alive" {
		t.Fatal(got)
	}
	checkNoPendingRequests(t, s)
}

func TestCacheWriterCancellation(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	synctest.Test(t, func(t *testing.T) {
		source, w := pageTestMap(ready)
		s := source.session
		m := s.v1StreamManagerCache
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		active := runListenerOp(func() error { return source.Clear(ctx) })
		stale := <-w.sent
		// Queue behind readiness, then behind the active Send. The budget
		// must include both waits and cannot restart at the writer.
		release, err := s.connectGate.enter(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		queued := runListenerOp(func() error { return source.Truncate(t.Context()) })
		synctest.Wait()
		time.Sleep(600 * time.Millisecond)
		release()
		synctest.Wait()
		stop(errors.New("interrupted send"))
		synctest.Wait()
		select {
		case err := <-active:
			if !errors.Is(err, context.Cause(ctx)) || !errors.Is(err, ErrUncertainMutation) {
				t.Fatal(err)
			}
		default:
			t.Fatal("canceled caller waited for Send")
		}
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-queued:
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUncertainMutation) {
				t.Fatal(err)
			}
		default:
			t.Fatal("writer wait reset the request deadline")
		}
		checkNoPendingRequests(t, s)
		close(w.resume)
		synctest.Wait()
		if len(w.sent) != 0 {
			t.Fatal("expired request sent")
		}
		next := runListenerOp(func() error { return source.Clear(t.Context()) })
		id := <-w.sent
		m.processResponse(stale, &responseMessage{complete: true})
		m.processResponse(id, &responseMessage{complete: true})
		if err := <-next; err != nil {
			t.Fatal(err)
		}
		checkNoPendingRequests(t, s)
	})
}

func TestCacheTerminalResponse(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	source, w := pageTestMap(ready)
	close(w.resume)
	m := source.session.v1StreamManagerCache
	for _, test := range []struct{ mode, want string }{
		{"reject", "rejected"}, {"missing", "missing Put response"}, {"malformed", "unknown message type"},
		{"duplicate", "multiple Put responses"}, {"cancel", "stopped after payload"}, {"complete", ""},
	} {
		t.Run(test.mode, func(t *testing.T) {
			ctx, stop := context.WithCancelCause(t.Context())
			defer stop(nil)
			var result *string
			call := runListenerOp(func() error {
				var err error
				result, err = source.Put(ctx, 1, "new")
				return err
			})
			id := receiveListener(t, w.sent)
			switch test.mode {
			case "missing":
			case "malformed":
				m.processResponseMessage(id, &responseMessage{message: &anypb.Any{TypeUrl: "unknown"}})
			default:
				sendPageBytes(t, m, id, "\x15\"old\"")
				switch test.mode {
				case "reject":
					msg := "rejected"
					m.processResponse(id, &responseMessage{err: &msg})
				case "cancel":
					stop(errors.New(test.want))
				case "duplicate":
					sendPageBytes(t, m, id, "\x15\"other\"")
				}
			}
			m.processResponse(id, &responseMessage{complete: true})
			err := receiveListener(t, call)
			if errors.Is(err, ErrUncertainMutation) != (test.mode != "reject" && test.mode != "complete") {
				t.Errorf("wrong uncertainty for %s: %v", test.mode, err)
			}
			if test.want == "" {
				if err != nil || result == nil || *result != "old" {
					t.Fatal(result, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.want) || result != nil {
				t.Fatal(result, err)
			}
			checkNoPendingRequests(t, source.session)
		})
	}
}

func TestCacheCancellationFencesNearFills(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	var m NamedMap[int, string]
	open := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[int, string](s, "fenced", WithNearCache(&NearCacheOptions{HighUnits: 8, InvalidationStrategy: ListenAllInvalidate}))
		return err
	})
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, open)
	bc := m.getBaseClient()
	bc.nearCache.Put(1, "old")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	change := runListenerOp(func() error { _, err := m.Put(ctx, 1, "new"); return err })
	pending := receiveListener(t, calls)
	if bc.nearCache.Size() != 0 {
		t.Fatal("pre-write entry retained")
	}
	_, fill := bc.lookupNear(bc.nearGeneration(), 1)
	stop()
	if err := receiveListener(t, change); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if fill != nil {
		old := "old"
		fill.value = &old
		bc.finishNear(t.Context(), 1, fill, true)
	}
	pending.send(t, "ack")
	if bc.nearCache.Size() != 0 {
		t.Fatal("overlapping fill survived cancellation")
	}
	noNearFills(t, m)
	checkNoPendingRequests(t, s)
}

func TestCacheSendFailure(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	source, _ := pageTestMap(ready)
	m := source.session.v1StreamManagerCache
	failure := errors.New("send failed")
	m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
		return failure
	}}
	if err := source.Clear(t.Context()); !errors.Is(err, failure) || !errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	checkNoPendingRequests(t, source.session)
	// EOF on Send does not contain the final receive status.
	sent := make(chan int64, 1)
	m.eventStream.grpcStream = &messagingWire{send: func(req *pb.ProxyRequest) error {
		sent <- req.Id
		return io.EOF
	}}
	call := runListenerOp(func() error { return source.Clear(t.Context()) })
	id := receiveListener(t, sent)
	msg := "refused"
	m.processResponse(id, &responseMessage{err: &msg})
	if err := receiveListener(t, call); err == nil || err.Error() != "error: refused" {
		t.Fatal(err)
	}
	checkNoPendingRequests(t, source.session)
}

func TestV1CacheResponseIdentity(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	source, w := pageTestMap(ready)
	close(w.resume)
	m := source.session.v1StreamManagerCache
	number, err := anypb.New(wrapperspb.Int32(12))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		op      pb.NamedCacheRequestType
		id      int32
		payload *anypb.Any
	}{
		{"negative ensure", pb.NamedCacheRequestType_EnsureCache, -1, nil},
		{"ensure with data", pb.NamedCacheRequestType_EnsureCache, 42, number},
		{"conflicting cache", pb.NamedCacheRequestType_Size, 2, number},
		{"foreign clear", pb.NamedCacheRequestType_Clear, 2, nil},
		{"clear with data", pb.NamedCacheRequestType_Clear, 1, number},
		{"bulk with data", pb.NamedCacheRequestType_PutAll, 1, number},
		{"index with data", pb.NamedCacheRequestType_Index, 1, number},
		{"truncate with data", pb.NamedCacheRequestType_Truncate, 1, number},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := m.newGenericNamedCacheRequest(source.name, tc.op)
			if tc.op == pb.NamedCacheRequestType_EnsureCache {
				req, err = m.newEnsureCacheRequest("fresh")
			}
			if err != nil {
				t.Fatal(err)
			}
			bad := runListenerOp(func() error { _, err := m.cacheResponse(t.Context(), req, tc.op); return err })
			id := receiveListener(t, w.sent)
			var n int
			other := runListenerOp(func() error { var err error; n, err = source.Size(t.Context()); return err })
			sibling := receiveListener(t, w.sent)
			m.processResponse(id, &responseMessage{namedCacheResponse: &pb.NamedCacheResponse{CacheId: tc.id, Message: tc.payload}})
			m.processResponse(id, &responseMessage{complete: true})
			if err := receiveListener(t, bad); err == nil {
				t.Error("accepted invalid response")
			}
			m.processResponse(id, &responseMessage{namedCacheResponse: &pb.NamedCacheResponse{CacheId: 1, Message: number}})
			m.processResponse(id, &responseMessage{complete: true})
			// Java can omit the cache ID on data responses.
			m.processResponse(sibling, &responseMessage{namedCacheResponse: &pb.NamedCacheResponse{Message: number}})
			m.processResponse(sibling, &responseMessage{complete: true})
			if err := receiveListener(t, other); err != nil || n != 12 {
				t.Fatalf("sibling size %d, %v", n, err)
			}
			checkNoPendingRequests(t, source.session)
		})
	}
}
