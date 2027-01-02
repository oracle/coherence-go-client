/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func newGeneration(t *testing.T) (*Session, *Session) {
	t.Helper()
	a, b := net.Pipe()
	s, peer := newSession(a), newSession(b)
	s.serviceID = 2
	s.profile = Profile{Messaging: messaging, Service: serviceMin, NamedCache: namedCacheMin}
	t.Cleanup(s.Close)
	t.Cleanup(peer.Close)
	check(t, b.SetDeadline(time.Now().Add(5*time.Second)))
	return s, peer
}

func ensureReply(t *testing.T, peer *Session) {
	t.Helper()
	expectRequest(t, peer, "020101004201")
	m := message(wireBytes(t, "020001004201"))
	check(t, m.field(3, "channel:7#NamedCacheProtocol"))
	respond(t, peer, m)
	expectRequest(t, peer, "000d03004202014107")
	respond(t, peer, wireBytes(t, "000e04004202034107"))
}

func TestGenerationIsolation(t *testing.T) {
	a, p := newGeneration(t)
	b, q := newGeneration(t)
	var attempts atomic.Int32
	client, err := newClient(t.Context(), func(context.Context) (*Session, error) {
		switch attempts.Add(1) {
		case 1:
			return a, nil
		case 2:
			return b, nil
		default:
			return nil, errors.New("unexpected replay")
		}
	})
	check(t, err)
	defer client.Close()
	var handle *Handle
	done := make(chan error, 1)
	go func() { h, e := client.Ensure(t.Context(), "test"); handle = h; done <- e }()
	ensureReply(t, p)
	check(t, <-done)
	k := stringKey(t, "k")
	go func() { _, e := handle.Remove(t.Context(), k); done <- e }()
	expectRequest(t, p, "07060a004203")
	p.Close()
	if e := <-done; !errors.Is(e, ErrUncertain) || client.IsClosed() || client.Profile() != (Profile{}) || attempts.Load() != 1 {
		t.Fatalf("unexpected failure disposition %v", e)
	}
	// Deliberately reuse the old numeric service, channel and request IDs.
	go func() { _, _, e := handle.Lookup(t.Context(), k); done <- e }()
	ensureReply(t, q)
	expectRequest(t, q, "07150a004203")
	a.Close()
	if _, e := p.conn.Write([]byte{1}); e == nil {
		t.Fatal("late bytes delivered")
	}
	if current := client.Profile(); current.Generation != 2 || current.NamedCache != 10 {
		t.Fatalf("replacement retired: %+v", current)
	}
	respond(t, q, wireBytes(t, "07000a004203035b00"))
	check(t, <-done)
	if attempts.Load() != 2 {
		t.Fatal("unexpected extra dial")
	}
}

func TestReleaseDuringRecovery(t *testing.T) {
	old, _ := newGeneration(t)
	next, peer := newGeneration(t)
	entered, allow := make(chan struct{}), make(chan struct{})
	client, err := newClient(t.Context(), func(context.Context) (*Session, error) { return old, nil })
	check(t, err)
	defer client.Close()
	h := &Handle{client: client, name: "test", generation: 1}
	old.Close()
	client.connect = func(ctx context.Context) (*Session, error) {
		close(entered)
		select {
		case <-allow:
			return next, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	k := stringKey(t, "k")
	result := make(chan error, 1)
	go func() { _, e := h.Remove(t.Context(), k); result <- e }()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.Release(ctx)
	close(allow)
	if e := <-result; !errors.Is(e, ErrReleased) || errors.Is(e, ErrUncertain) {
		t.Fatalf("released write %v", e)
	}
	// No channel for the released handle should have reached the wire.
	var fresh *Handle
	go func() { f, e := client.Ensure(t.Context(), "test"); fresh = f; result <- e }()
	ensureReply(t, peer)
	check(t, <-result)
	h.Release(t.Context())
	go func() { _, _, e := fresh.Lookup(t.Context(), k); result <- e }()
	expectRequest(t, peer, "07150a004203")
	respond(t, peer, wireBytes(t, "07000a004203035b00"))
	check(t, <-result)
}

func TestCloseDuringRecovery(t *testing.T) {
	s, _ := newGeneration(t)
	client, err := newClient(t.Context(), func(context.Context) (*Session, error) { return s, nil })
	check(t, err)
	defer client.Close()
	s.Close()
	started := make(chan struct{})
	client.connect = func(ctx context.Context) (*Session, error) { close(started); <-ctx.Done(); return nil, ctx.Err() }
	done := make(chan error, 2)
	run := func() { _, e := client.Ensure(t.Context(), "cache"); done <- e }
	go run()
	<-started
	go run()
	client.Close()
	for range 2 {
		select {
		case e := <-done:
			if !errors.Is(e, net.ErrClosed) || errors.Is(e, ErrUncertain) {
				t.Fatalf("close: %v", e)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("close did not wake dial and queue")
		}
	}
}

func TestBudgetAndNoReplay(t *testing.T) {
	s, peer := newGeneration(t)
	c, err := newClient(t.Context(), func(context.Context) (*Session, error) { return s, nil })
	check(t, err)
	defer c.Close()
	h := &Handle{client: c, name: "test", generation: 1}
	s.caches["test"] = &Cache{session: s, name: "test", id: 7}
	k := stringKey(t, "k")
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	go func() { _, e := h.Remove(ctx, k); result <- e }()
	expectRequest(t, peer, "07060a004201")
	queued, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	if _, e := h.Remove(queued, k); !errors.Is(e, context.DeadlineExceeded) || errors.Is(e, ErrUncertain) {
		t.Fatalf("queued mutation: %v", e)
	}
	if e := <-result; !errors.Is(e, ErrUncertain) || !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("dispatched mutation: %v", e)
	}
	expectClosed(t, peer)
}
