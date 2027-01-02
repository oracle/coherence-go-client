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
	"testing"
	"time"

	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func destroyPair(t *testing.T, s *Session) (NamedCache[int, string], NamedMap[int, string]) {
	t.Helper()
	c, err := GetNamedCache[int, string](s, "orders")
	if err != nil {
		t.Fatal(err)
	}
	m, err := GetNamedMap[int, string](s, "orders")
	if err != nil {
		t.Fatal(err)
	}
	return c, m
}

func checkNoPendingRequests(t *testing.T, s *Session) {
	t.Helper()
	m := s.v1StreamManagerCache
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	if len(m.requests) != 0 {
		t.Fatalf("leaked requests: %v", m.requests)
	}
}

func TestCacheDestroyMatchingComplete(t *testing.T) {
	for _, order := range []string{"event first", "complete first", "early event then error"} {
		t.Run(order, func(t *testing.T) {
			s, calls := newListenerSession(t, "v1", false)
			cache, sibling := destroyPair(t, s)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			callback := make(chan error, 2)
			unblock := make(chan struct{})
			defer close(unblock)
			events := make(chan MapLifecycleEventType, 8)
			cache.AddLifecycleListener(NewMapLifecycleListener[int, string]().OnDestroyed(func(e MapLifecycleEvent[int, string]) {
				// Re-enter the session, then block until after Destroy returns.
				_, err := GetNamedCache[int, string](s, "orders")
				callback <- err
				<-unblock
			}))
			sibling.AddLifecycleListener(NewMapLifecycleListener[int, string]().OnAny(func(e MapLifecycleEvent[int, string]) { events <- e.Type() }))
			result := runListenerOp(func() error { return cache.Destroy(ctx) })
			req := receiveListener(t, calls)
			if req.request != pb1.NamedCacheRequestType_Destroy || req.cacheID != 1 {
				t.Fatalf("wrong destroy request: %+v", req)
			}
			req.send(t, "unrelated", "intermediate")
			if order != "complete first" {
				req.send(t, "destroyed", "destroyed")
				requireListenerSuccess(t, callback)
				select {
				case err := <-result:
					t.Fatalf("early return: %v", err)
				default:
				}
			}
			if order == "early event then error" {
				req.send(t, "reject")
				if err := receiveListener(t, result); err == nil || err.Error() != "rejected" {
					t.Fatalf("destroy error: %v", err)
				}
			} else {
				req.send(t, "ack")
				requireListenerSuccess(t, result)
			}
			if order == "complete first" {
				requireListenerSuccess(t, callback)
			}
			for _, want := range []MapLifecycleEventType{Destroyed, Released} {
				if got := receiveListener(t, events); got != want {
					t.Fatalf("got %s, want %s", got, want)
				}
			}
			for _, old := range []NamedMap[int, string]{cache, sibling} {
				if _, err := old.Size(ctx); !errors.Is(err, ErrDestroyed) {
					t.Fatalf("old handle: %v", err)
				}
				old.Release()
			}

			// Submit delayed messages before a barrier on the replacement ID.
			req.send(t, "destroyed", "ack", "reject")
			fresh, other := destroyPair(t, s)
			if fresh == cache || other == sibling {
				t.Fatal("reused destroyed handle")
			}
			done := runListenerOp(func() error { return other.Clear(ctx) })
			op := receiveListener(t, calls)
			if op.cacheID != 2 || op.request != pb1.NamedCacheRequestType_Clear {
				t.Fatalf("replacement used wrong ID: %+v", op)
			}
			op.send(t, "ack")
			requireListenerSuccess(t, done)
			if len(events) != 0 || len(callback) != 0 {
				t.Fatal("duplicate lifecycle notification")
			}
			checkNoPendingRequests(t, s)
		})
	}
}

func TestCacheDestroyFailure(t *testing.T) {
	for _, failure := range []string{"rejected", "canceled", "timeout", "EOF", "pre-canceled"} {
		t.Run(failure, func(t *testing.T) {
			s, calls := newListenerSession(t, "v1", failure == "EOF")
			cache, m := destroyPair(t, s)
			cause := errors.New("caller stopped")
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if failure == "pre-canceled" {
				cancel(cause)
			}
			if failure == "timeout" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 250*time.Millisecond)
				defer stop()
			}
			result := runListenerOp(func() error { return m.Destroy(ctx) })
			var req listenerCall
			var want error
			switch failure {
			case "EOF":
				want = io.EOF
			case "pre-canceled":
				want = cause
			default:
				req = receiveListener(t, calls)
				if req.request != pb1.NamedCacheRequestType_Destroy {
					t.Fatal(req.request)
				}
				switch failure {
				case "canceled":
					cancel(cause)
					want = cause
				case "timeout":
					want = context.DeadlineExceeded
				case "rejected":
					req.send(t, "reject")
				}
			}
			err := receiveListener(t, result)
			if errors.Is(err, ErrUncertainMutation) != (failure != "pre-canceled" && failure != "rejected") {
				t.Errorf("wrong uncertainty for %s: %v", failure, err)
			}
			if err == nil || (want != nil && !errors.Is(err, want)) || (want == nil && err.Error() != "rejected") {
				t.Fatalf("destroy returned %v", err)
			}
			checkNoPendingRequests(t, s)
			if failure == "EOF" {
				return
			}
			same, m2 := destroyPair(t, s)
			if same != cache || m2 != m {
				t.Fatal("retired handle without a terminal destroy")
			}
			retry := runListenerOp(func() error { return cache.Destroy(t.Context()) })
			next := receiveListener(t, calls)
			if next.cacheID != 1 {
				t.Fatalf("retry on wrong ID: %d", next.cacheID)
			}
			if req.reply != nil {
				req.send(t, "ack", "reject")
			}
			next.send(t, "ack")
			requireListenerSuccess(t, retry)
			if s.getCacheID("orders") != nil {
				t.Fatal("surviving ID after completion")
			}
			checkNoPendingRequests(t, s)
		})
	}
}

func TestCacheDestroyInFlight(t *testing.T) {
	for _, action := range []string{"release", "cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			s, calls := newListenerSession(t, "v1", false)
			cache, sibling := destroyPair(t, s)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := runListenerOp(func() error { return sibling.Destroy(ctx) })
			original := receiveListener(t, calls)
			if err := cache.Destroy(t.Context()); err == nil {
				t.Fatal("concurrent destroy on the same ID succeeded")
			}
			if action == "close" {
				s.Close()
				if err := receiveListener(t, done); err == nil {
					t.Fatal("closed session reported success")
				}
				checkNoPendingRequests(t, s)
				return
			}

			if action == "cancel" {
				cancel()
				if err := receiveListener(t, done); !errors.Is(err, context.Canceled) {
					t.Fatalf("destroy cancellation: %v", err)
				}
			}
			cache.Release()
			sibling.Release()
			fresh, _ := destroyPair(t, s)
			next := runListenerOp(func() error { return fresh.Destroy(t.Context()) })
			replacement := receiveListener(t, calls)
			if replacement.cacheID == original.cacheID {
				t.Fatal("server did not assign a new ID")
			}
			original.send(t, "destroyed", "ack", "reject")
			if action == "release" {
				requireListenerSuccess(t, done)
			}
			// A different result on the replacement proves the old terminal
			// messages neither completed its waiter nor removed its ID.
			replacement.send(t, "reject")
			if err := receiveListener(t, next); err == nil || err.Error() != "rejected" {
				t.Fatalf("replacement destroy: %v", err)
			}
			if id := s.getCacheID("orders"); id == nil || *id != replacement.cacheID {
				t.Fatal("lost replacement ID")
			}
			checkNoPendingRequests(t, s)
		})
	}
}
