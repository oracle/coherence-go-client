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
)

func TestCacheInboxIsolation(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	synctest.Test(t, func(t *testing.T) {
		source, w := pageTestMap(ready)
		close(w.resume)
		m := source.session.v1StreamManagerCache
		rows := source.KeySet(t.Context())
		id := <-w.sent
		// A nonempty cookie must not trigger continuation after an error.
		sendPageBytes(t, m, id, "next", "\x151", "\x152", "\x153", "\x154")
		synctest.Wait()
		if len(rows) != 1 {
			t.Fatal("expected a paused consumer")
		}
		done := runListenerOp(func() error { return source.Clear(t.Context()) })
		sibling := <-w.sent
		failure := "rejected"
		m.processResponse(id, &responseMessage{err: &failure})
		m.processResponse(id, &responseMessage{complete: true})
		m.processResponse(sibling, &responseMessage{complete: true})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 4; i++ {
			if row := <-rows; row == nil || row.Err != nil || row.Key != i {
				t.Fatalf("row %d: %+v", i, row)
			}
		}
		if row := <-rows; row == nil || row.Err == nil || row.Err.Error() != "error: rejected" {
			t.Fatal(row)
		}
		if _, ok := <-rows; ok || len(w.sent) != 0 {
			t.Fatal("continued after failure")
		}
		synctest.Wait()
		checkNoPendingRequests(t, source.session)
	})
}

func TestCacheInboxLimits(t *testing.T) {
	for _, large := range []bool{true, false} {
		q := newCacheInbox()
		row := &pb.NamedCacheResponse{CacheId: 1}
		count := maxCacheRows
		if large {
			row.Message = &anypb.Any{Value: make([]byte, maxCacheBytes/2)}
			count = 1
		}
		for i := 0; i < count+1; i++ {
			q.push(&responseMessage{namedCacheResponse: row})
		}
		q.push(&responseMessage{complete: true})
		for i := 0; i < count; i++ {
			if got, done, err := q.take(); got != row || done || err != nil {
				t.Fatalf("row %d: %v %v", i, done, err)
			}
		}
		if _, done, err := q.take(); !done || !errors.Is(err, ErrCacheStreamOverflow) || q.bytes != 0 {
			t.Fatal(done, err, q.bytes)
		}
	}
}

func TestCacheInboxTerminalOrder(t *testing.T) {
	r := proxyRequestChannel{inbox: newCacheInbox(), stream: &eventStreamV1{listenerStream: newListenerStream()}}
	r.inbox.push(&responseMessage{namedCacheResponse: &pb.NamedCacheResponse{CacheId: 1}})
	r.inbox.push(&responseMessage{complete: true})
	close(r.stream.done)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	const kind = pb.NamedCacheRequestType_GetAll
	if row, err := r.next(ctx, kind); row != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(row, err)
	}
	if row, err := r.next(t.Context(), kind); row == nil || err != nil {
		t.Fatal(row, err)
	}
	if row, err := r.next(t.Context(), kind); row != nil || err != nil {
		t.Fatal(row, err)
	}
}

func TestCacheInboxBurst(t *testing.T) {
	for _, mode := range []string{"drain", "cancel", "stalled"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newCacheInbox()
				row := &responseMessage{namedCacheResponse: &pb.NamedCacheResponse{CacheId: 1}}
				for range maxCacheRows {
					q.push(row)
				}
				done := make(chan struct{})
				go func() { q.push(row); close(done) }()
				synctest.Wait()
				if q.drained == nil {
					t.Fatal("expected bounded backpressure")
				}
				take := func() {
					t.Helper()
					if got, finished, err := q.take(); got != row.namedCacheResponse || finished || err != nil {
						t.Fatal(got, finished, err)
					}
				}
				switch mode {
				case "drain":
					for range 256 {
						take()
					}
					<-done
					if len(q.rows) != maxCacheRows-255 || q.finished {
						t.Fatal(len(q.rows), q.err)
					}
				case "cancel":
					q.retire()
					<-done
					if !q.finished || len(q.rows) != 0 {
						t.Fatal("consumer retained")
					}
				case "stalled":
					// Reading one row must not buy a fresh timeout for the next row.
					take()
					<-done
					if !errors.Is(q.err, ErrCacheStreamOverflow) {
						t.Fatal(q.err)
					}
				}
			})
		})
	}
}
