/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/connectivity"
)

func loseListeners(t *testing.T, r *listenerRecovery) {
	t.Helper()
	// gRPC publishes its picker before the Ready state. Even an acknowledged
	// listener can still see Connecting on the in-memory transport. Establish
	// the ready-channel precondition before dropping just the listener stream.
	conn := r.session.conn
	if conn.GetState() == connectivity.Connecting {
		ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
		defer stop()
		if !conn.WaitForStateChange(ctx, connectivity.Connecting) {
			t.Fatalf("waiting for listener channel startup: %v", ctx.Err())
		}
	}
	if state := conn.GetState(); state != connectivity.Ready {
		t.Fatalf("before stream loss: %v", state)
	}
	r.mu.Lock()
	cancel, stream := r.cancel, r.stream
	r.mu.Unlock()
	cancel()
	receiveListener(t, stream.done)
	if state := r.session.conn.GetState(); state != connectivity.Ready {
		t.Fatal(state)
	}
}

func settled(t *testing.T, r *listenerRecovery) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !r.available() {
		if time.Now().After(deadline) {
			t.Fatal("listener stream never became ready")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestListenerRecovery(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "one")
			if err != nil {
				t.Fatal(err)
			}
			r := m.getBaseClient().listeners.set.recovery
			ctx := t.Context()
			first, k1 := recordingListener()
			second, k2 := recordingListener()
			third, removed := recordingListener()
			first.SetSynchronous()
			first.SetPriming()
			done := runListenerOp(func() error { return m.AddKeyListener(ctx, first, 0) })
			initial := receiveListener(t, calls)
			if initial.priming {
				t.Fatal("priming on shared stream")
			}
			initial.send(t, "ack")
			answerPrime(t, calls)
			requireListenerSuccess(t, done)
			if got := receiveListener(t, k1); got != "prime" {
				t.Fatal(got)
			}
			for _, l := range []MapListener[int, string]{second, third} {
				if err = m.AddKeyListener(ctx, l, 0); err != nil {
					t.Fatal(err)
				}
			}
			if err = m.RemoveKeyListener(ctx, third, 0); err != nil {
				t.Fatal(err)
			}
			filter, f1 := recordingListener()
			also, f2 := recordingListener()
			done = runListenerOp(func() error { return m.AddListenerLite(ctx, filter) })
			sub := receiveListener(t, calls)
			sub.send(t, "ack")
			requireListenerSuccess(t, done)
			if err = m.AddListenerLite(ctx, also); err != nil {
				t.Fatal(err)
			}
			for i := range 3 {
				loseListeners(t, r)
				if i == 0 {
					receiveListener(t, calls).send(t, "failed", "ack")
					last := receiveListener(t, calls)
					if r.available() {
						t.Fatal("partially restored")
					}
					pending, cancel := context.WithCancel(ctx)
					stopped := runListenerOp(func() error { return m.RemoveKeyListener(pending, second, 0) })
					cancel()
					if err = receiveListener(t, stopped); !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					last.send(t, "reject")
				}
				a := receiveListener(t, calls)
				a.send(t, "ack")
				b := receiveListener(t, calls)
				final := b
				if a.filterID != 0 {
					a, b = b, a
				}
				if !a.subscribe || a.filterID != 0 || a.lite || !b.subscribe || !b.lite || b.filterID != sub.filterID {
					t.Fatalf("unexpected groups: %+v %+v", a, b)
				}
				if a.priming || (protocol == "v1" && !a.synchronous) {
					t.Fatal("lost listener flags")
				}
				// Only the final ACK may release provisional deliveries.
				if r.available() {
					t.Fatal("published before the second ACK")
				}
				final.send(t, "unrelated")
				b.send(t, "received")
				final.send(t, "ack")
				prime := receiveListener(t, calls)
				if !prime.priming || r.available() || len(k1) != 0 {
					t.Fatal("published before restored prime")
				}
				prime.send(t, "prime", "ack")
				for _, ch := range []<-chan string{k1, k2, f1, f2} {
					if got := receiveListener(t, ch); got != "received" {
						t.Fatal(got)
					}
				}
				if got := receiveListener(t, k1); got != "prime" {
					t.Fatal(got)
				}
				settled(t, r)
				if len(removed) != 0 {
					t.Fatal("removed listener restored")
				}
			}
			for _, ch := range []<-chan string{k1, k2, f1, f2} {
				if len(ch) != 0 {
					t.Fatal("duplicate delivery")
				}
			}
		})
	}
}

func TestListenerSharedCacheID(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	m, err := GetNamedMap[int, string](s, "same")
	if err != nil {
		t.Fatal(err)
	}
	c, err := GetNamedCache[int, string](s, "same")
	if err != nil {
		t.Fatal(err)
	}
	a, x := recordingListener()
	b, y := recordingListener()
	done := runListenerOp(func() error { return m.AddListener(t.Context(), a) })
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, done)
	if err = c.AddListener(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	loseListeners(t, &s.cacheRecovery)
	shared := receiveListener(t, calls)
	shared.send(t, "ack", "both")
	if receiveListener(t, x) != "both" || receiveListener(t, y) != "both" {
		t.Fatal("same-name event shadowed")
	}
	m.Release()
	if s.getCacheID("same") == nil {
		t.Fatal("sibling lost its cache ID")
	}
	shared.send(t, "cache")
	if receiveListener(t, y) != "cache" || len(x) != 0 {
		t.Fatal("released map received an event")
	}
	done = runListenerOp(func() error { return c.RemoveListener(t.Context(), b) })
	remove := receiveListener(t, calls)
	if remove.subscribe || remove.filterID != shared.filterID {
		t.Fatal("incorrect final unsubscribe")
	}
	remove.send(t, "ack")
	requireListenerSuccess(t, done)
}

func TestListenerRecoveryShutdown(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, release := range []bool{false, true} {
			name := protocol + "/close"
			if release {
				name = protocol + "/release"
			}
			t.Run(name, func(t *testing.T) {
				s, calls := newListenerSession(t, protocol, false)
				m, err := GetNamedMap[int, string](s, "closed")
				if err != nil {
					t.Fatal(err)
				}
				listener, ch := recordingListener()
				done := runListenerOp(func() error { return m.AddListener(t.Context(), listener) })
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, done)
				loseListeners(t, m.getBaseClient().listeners.set.recovery)
				receiveListener(t, calls).send(t, "discard")
				done = runListenerOp(func() error {
					if release {
						m.Release()
					} else {
						s.Close()
					}
					return nil
				})
				requireListenerSuccess(t, done)
				if len(ch) != 0 {
					t.Fatal("failed generation escaped")
				}
			})
		}
	}
}

func TestListenerNearGeneration(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			var m NamedMap[int, string]
			done := runListenerOp(func() error {
				var err error
				m, err = GetNamedMap[int, string](s, "near", WithNearCache(&NearCacheOptions{HighUnits: 10}))
				return err
			})
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			bc := m.getBaseClient()
			stale := bc.nearGeneration()
			if stale == nil {
				t.Fatal("no initial generation")
			}
			bc.nearCache.Put(0, "before")
			loseListeners(t, bc.listeners.set.recovery)
			sub := receiveListener(t, calls)
			if bc.nearGeneration() != nil || bc.nearCache.Size() != 0 {
				t.Fatal("cache usable during gap")
			}
			sub.send(t, "reject")
			sub = receiveListener(t, calls)
			if bc.nearGeneration() != nil {
				t.Fatal("cache available before fresh ACK")
			}
			sub.send(t, "ack")
			settled(t, bc.listeners.set.recovery)
			bc.withNearCache(stale, func() { t.Fatal("stale fill admitted") })
			if bc.nearGeneration() == nil {
				t.Fatal("not restored")
			}
		})
	}
}

func TestListenerStaleRequest(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	m, err := GetNamedMap[int, string](s, "one")
	if err != nil {
		t.Fatal(err)
	}
	manager := s.v1StreamManagerCache
	stale, err := manager.newGenericNamedCacheRequest("one", pb.NamedCacheRequestType_Size)
	if err != nil {
		t.Fatal(err)
	}
	// Withhold a reply. The old waiter must fail once, well before the
	// five-second request timeout, without replaying Size on the new stream.
	done := runListenerOp(func() error { _, err := m.Size(t.Context()); return err })
	receiveListener(t, calls)
	loseListeners(t, &s.cacheRecovery)
	if err = receiveListener(t, done); !errors.Is(err, ErrListenerUnavailable) {
		t.Fatal(err)
	}
	settled(t, &s.cacheRecovery)
	if _, err = manager.submitRequest(t.Context(), stale, pb.NamedCacheRequestType_Size); !errors.Is(err, ErrListenerUnavailable) {
		t.Fatalf("request built with stale cache ID: %v", err)
	}
	requireNoPendingListener(t, m)
}

func TestListenerQueueOverflow(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "slow")
			if err != nil {
				t.Fatal(err)
			}
			block := make(chan struct{})
			defer func() {
				if block != nil {
					close(block)
				}
			}()
			gate := block
			got := make(chan string, 2)
			l := NewMapListener[int, string]().OnAny(func(e MapEvent[int, string]) {
				v, _ := e.NewValue()
				got <- *v
				if *v == "first" {
					<-gate
				}
			})
			done := runListenerOp(func() error { return m.AddListener(t.Context(), l) })
			old := receiveListener(t, calls)
			old.send(t, "ack", "first")
			requireListenerSuccess(t, done)
			if receiveListener(t, got) != "first" {
				t.Fatal("missing first event")
			}
			for range maxQueuedDeliveries + 1 {
				old.send(t, "discard")
			}
			fresh := receiveListener(t, calls)
			fresh.send(t, "ack", "fresh")
			settled(t, m.getBaseClient().listeners.set.recovery)
			close(block)
			block = nil
			if value := receiveListener(t, got); value != "fresh" {
				t.Fatal(value)
			}
		})
	}
}

func TestListenerReleaseAndReuse(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	m, err := GetNamedMap[int, string](s, "same")
	if err != nil {
		t.Fatal(err)
	}
	listener, ch := recordingListener()
	done := runListenerOp(func() error { return m.AddListener(t.Context(), listener) })
	first := receiveListener(t, calls)
	first.send(t, "ack")
	requireListenerSuccess(t, done)
	done = runListenerOp(func() error { m.Release(); return nil })
	detach := receiveListener(t, calls)
	if detach.subscribe || detach.filterID != first.filterID {
		t.Fatal("stale subscription left behind")
	}
	detach.send(t, "ack")
	requireListenerSuccess(t, done)
	fresh, err := GetNamedMap[int, string](s, "same")
	if err != nil {
		t.Fatal(err)
	}
	replacement, got := recordingListener()
	done = runListenerOp(func() error { return fresh.AddListener(t.Context(), replacement) })
	active := receiveListener(t, calls)
	active.send(t, "ack")
	requireListenerSuccess(t, done)
	m.Release()
	first.send(t, "old")
	active.send(t, "current")
	if receiveListener(t, got) != "current" || len(ch) != 0 {
		t.Fatal("stale route delivered")
	}
}

// A subscription ACK and its first notification can be adjacent responses.
// Stream IDs may restart on a fresh v1 stream. A tardy close for the old
// stream must not cancel it or route another callback to the old owner.
func TestListenerReboundFirstEvent(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "rebind")
			if err != nil {
				t.Fatal(err)
			}
			owner, events := recordingListener()
			done := runListenerOp(func() error { return m.AddListener(t.Context(), owner) })
			initial := receiveListener(t, calls)
			initial.send(t, "ack", "first")
			requireListenerSuccess(t, done)
			if got := receiveListener(t, events); got != "first" {
				t.Fatal(got)
			}
			recovery := m.getBaseClient().listeners.set.recovery
			recovery.mu.Lock()
			oldClose, oldStream := recovery.cancel, recovery.stream
			recovery.mu.Unlock()
			loseListeners(t, recovery)
			next := receiveListener(t, calls)
			if next.cacheID != initial.cacheID || next.filterID != initial.filterID || !next.subscribe {
				t.Fatal("expected reused route on replacement stream")
			}
			next.send(t, "ack", "second")
			settled(t, recovery)
			oldClose()
			recovery.mu.Lock()
			fresh := recovery.stream != oldStream && recovery.availableLocked()
			recovery.mu.Unlock()
			if !fresh {
				t.Fatal("stale close affected replacement")
			}
			next.send(t, "third")
			for _, want := range []string{"second", "third"} {
				if got := receiveListener(t, events); got != want {
					t.Fatalf("got %s want %s", got, want)
				}
			}
		})
	}
}
