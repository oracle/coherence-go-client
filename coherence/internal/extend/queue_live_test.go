/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func openQueues(t *testing.T, ctx context.Context, address string) *coherence.Session {
	t.Helper()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithTransport(coherence.TransportExtend), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFMessaging(), coherence.WithVerifiedExtendQueues(
		coherence.VerifiedExtendQueue{Name: "fifo", Type: coherence.Queue},
		coherence.VerifiedExtendQueue{Name: "δ-billing", Type: coherence.Dequeue, Expiry: true},
		coherence.VerifiedExtendQueue{Name: "ordinary", Type: coherence.Queue},
		coherence.VerifiedExtendQueue{Name: "paged", Type: coherence.Queue},
		coherence.VerifiedExtendQueue{Name: "held", Type: coherence.Queue},
		coherence.VerifiedExtendQueue{Name: "lifecycle", Type: coherence.Queue},
		coherence.VerifiedExtendQueue{Name: "expiry", Type: coherence.Queue, Expiry: true},
	))
	check(t, err)
	t.Cleanup(s.Close)
	return s
}

func TestJavaQueues(t *testing.T) {
	jar := os.Getenv("EXTEND_COHERENCE_JAR")
	if jar == "" {
		t.Skip("set EXTEND_COHERENCE_JAR to the stock CE core JAR")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	addr, step := startInteractivePeer(t, ctx, jar, "QueuePeer")
	s := openQueues(t, ctx, addr.String())
	fifo, err := coherence.GetNamedQueue[int64](ctx, s, "fifo", coherence.Queue)
	check(t, err)
	q, err := coherence.GetNamedDeQueue[int64](ctx, s, "δ-billing")
	check(t, err)
	read := func(fn func(context.Context) (*int64, error), want int64) {
		t.Helper()
		value, e := fn(ctx)
		check(t, e)
		if value == nil || *value != want {
			t.Fatalf("expected %d got %v", want, value)
		}
	}
	read(fifo.PeekHead, 9007199254740993)
	read(q.PeekTail, 42)
	if _, err = coherence.Append(ctx, fifo, 31, time.Millisecond); !errors.Is(err, coherence.ErrQueueExpiryUnsupported) {
		t.Fatal(err)
	}
	id, err := coherence.Append(ctx, fifo, 9007199254740995, 0)
	check(t, err)
	if id != 1 {
		t.Fatal(id)
	}
	id, err = coherence.Prepend(ctx, q, 9007199254740997, coherence.QueueExpiryNever)
	check(t, err)
	if id != -1 {
		t.Fatal(id)
	}
	id, err = coherence.Append(ctx, q, 9007199254740999, 0)
	check(t, err)
	if id != 1 {
		t.Fatal(id)
	}
	step("ordered", false)
	read(q.PollHead, 71)
	read(q.PollHead, 9007199254740997)
	read(q.PollTail, 42)
	read(fifo.PollHead, 9007199254740995)
	for _, f := range []func(context.Context) (*int64, error){fifo.PeekHead, fifo.PollHead, q.PeekTail, q.PollTail} {
		v, e := f(ctx)
		check(t, e)
		if v != nil {
			t.Fatal("missing empty result")
		}
	}
	t.Log("Java verified associated keys and signed IDs, FIFO and deque ordered POF values in both directions")
	if _, err = coherence.GetNamedQueue[int64](ctx, s, "paged", coherence.PagedQueue); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatalf("paged queue: %v", err)
	}
	for _, name := range []string{"ordinary", "paged", "undeclared"} {
		if n, e := coherence.GetNamedQueue[int64](ctx, s, name, coherence.Queue); n != nil || !errors.Is(e, coherence.ErrUnsupportedOperation) {
			t.Fatalf("unsafe queue %s: %v", name, e)
		}
	}
	t.Log("ordinary, paged and undeclared caches refused")
	verifyQueueExpiry(t, ctx, s, step)
	verifyQueueLifecycle(t, ctx, s, openQueues(t, ctx, addr.String()), step)
	verifyLostQueueReply(t, ctx, addr.String(), step, false)
	verifyLostQueueReply(t, ctx, addr.String(), step, true)
	step("finish", true)
}

func verifyQueueExpiry(t *testing.T, ctx context.Context, s *coherence.Session, step func(string, bool)) {
	t.Helper()
	q, err := coherence.GetNamedQueue[int64](ctx, s, "expiry", coherence.Queue)
	check(t, err)
	for _, invalid := range []time.Duration{time.Microsecond, -2 * time.Millisecond} {
		if _, err = coherence.Append(ctx, q, 86, invalid); err == nil {
			t.Fatalf("accepted TTL %s", invalid)
		}
	}
	index, err := coherence.Append(ctx, q, 86, 600*time.Millisecond)
	check(t, err)
	if index != 0 {
		t.Fatal(index)
	}
	check(t, q.OfferTail(ctx, 88))
	_, err = coherence.Append(ctx, q, 87, coherence.QueueExpiryNever)
	check(t, err)
	value, err := q.PeekHead(ctx)
	check(t, err)
	if value == nil || *value != 86 {
		t.Fatal("positive TTL message missing")
	}
	// Probe actual storage expiry independently. An indexed peek during
	// eviction can observe the expired head before the next index entry.
	for _, transition := range []struct {
		command string
		want    int64
	}{{"shortExpired", 88}, {"expired", 87}} {
		step(transition.command, false)
		v, e := q.PeekHead(ctx)
		check(t, e)
		if v == nil || *v != transition.want {
			t.Fatalf("expected surviving head %d", transition.want)
		}
	}
	t.Log("positive and default expiry elapsed in order, Java independently verified never-expire survivor and zero insertion index")
}

func verifyQueueLifecycle(t *testing.T, ctx context.Context, s, other *coherence.Session, step func(string, bool)) {
	t.Helper()
	acquire := func(s *coherence.Session) coherence.NamedQueue[int64] {
		t.Helper()
		q, err := coherence.GetNamedQueue[int64](ctx, s, "lifecycle", coherence.Queue)
		check(t, err)
		return q
	}
	nullCheck, err := coherence.GetNamedQueue[any](ctx, s, "lifecycle", coherence.Queue)
	check(t, err)
	if err = nullCheck.OfferTail(ctx, nil); err == nil || errors.Is(err, coherence.ErrUncertainMutation) {
		t.Fatalf("expected local null rejection: %v", err)
	}
	n, err := nullCheck.Size(ctx)
	check(t, err)
	if n != 0 {
		t.Fatal("stored null")
	}
	nullCheck.Release()
	q, alias, sibling := acquire(s), acquire(s), acquire(other)
	if q != alias || sibling == q {
		t.Fatal("wrong owner")
	}
	if _, err := coherence.GetNamedQueue[string](ctx, s, "lifecycle", coherence.Queue); err == nil {
		t.Fatal("conflicting type")
	}
	if _, err := coherence.GetNamedDeQueue[int64](ctx, s, "lifecycle"); err == nil {
		t.Fatal("conflicting kind")
	}
	if _, err := coherence.GetNamedCache[string, string](s, "lifecycle"); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatal("raw cache alias", err)
	}
	if _, err := q.IsReady(ctx); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatal("readiness guessed", err)
	}
	events := make(chan coherence.QueueLifecycleEvent[int64], 12)
	listener := coherence.NewQueueLifecycleListener[int64]().OnAny(func(e coherence.QueueLifecycleEvent[int64]) { events <- e })
	expect := func(handle coherence.NamedQueue[int64], kind coherence.QueueLifecycleEventType) {
		t.Helper()
		select {
		case event := <-events:
			if event.Source() != handle || event.Type() != kind {
				t.Fatalf("unexpected event: %v", event)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("missing %s", kind)
		}
	}
	check(t, q.AddLifecycleListener(listener))
	check(t, q.OfferTail(ctx, 0))
	alias.Release()
	expect(q, coherence.QueueReleased)
	if _, err := q.PollHead(ctx); !errors.Is(err, coherence.ErrQueueDestroyedOrReleased) {
		t.Fatal("released alias", err)
	}
	fresh := acquire(s)
	q.Release()
	v, err := fresh.PeekHead(ctx)
	check(t, err)
	if v == nil || *v != 0 || fresh == q {
		t.Fatal("release or stale alias removed stored zero")
	}
	check(t, sibling.AddLifecycleListener(listener))
	check(t, fresh.Clear(ctx))
	empty, err := sibling.IsEmpty(ctx)
	check(t, err)
	if !empty {
		t.Fatal("clear failed")
	}
	check(t, fresh.OfferTail(ctx, 102))
	step("truncate", false)
	expect(sibling, coherence.QueueTruncated)
	empty, err = sibling.IsEmpty(ctx)
	check(t, err)
	if !empty {
		t.Fatal("truncate failed")
	}
	check(t, sibling.OfferTail(ctx, 103))
	check(t, fresh.Destroy(ctx))
	expect(sibling, coherence.QueueDestroyed)
	for _, handle := range []coherence.NamedQueue[int64]{fresh, sibling} {
		if err = handle.OfferTail(ctx, 104); !errors.Is(err, coherence.ErrQueueDestroyedOrReleased) {
			t.Fatal("retired queue usable", err)
		}
	}
	if _, err = coherence.GetNamedQueue[int64](ctx, s, "lifecycle", coherence.Queue); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatalf("destroyed index reused: %v", err)
	}
	t.Log("independent owners, shared release, stale aliases, clear, truncate and acknowledged destroy verified")
}

// Hold the real mutation response until Java verifies the storage outcome.
// Subsequent operations on this handle must never replay or rebind it.
func verifyLostQueueReply(t *testing.T, ctx context.Context, target string, step func(string, bool), poll bool) {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer func() { _ = l.Close() }()
	cacheDone := relayPrimary(ctx, l, target)
	s := openQueues(t, ctx, l.Addr().String())
	defer s.Close()
	hold, held, done, release := holdReply(ctx, l, target)
	defer release()
	q, err := coherence.GetNamedQueue[int64](ctx, s, "held", coherence.Queue)
	check(t, err)
	hold.Store(true)
	pending, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	mutate := func(c context.Context) error {
		if poll {
			_, err := q.PollHead(c)
			return err
		}
		return q.OfferTail(c, 77)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err = mutate(canceled); !errors.Is(err, context.Canceled) || errors.Is(err, coherence.ErrUncertainMutation) {
		t.Fatalf("pre-dispatch cancellation: %v", err)
	}
	go func() { result <- mutate(pending) }()
	select {
	case <-held:
	case e := <-result:
		t.Fatalf("premature reply: %v", e)
	case <-time.After(5 * time.Second):
		t.Fatal("no held reply")
	}
	command := "held"
	if poll {
		command = "polled"
	}
	step(command, false)
	cancel()
	select {
	case err = <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, coherence.ErrUncertainMutation) {
			t.Fatalf("missing uncertain mutation: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancel did not unblock")
	}
	select {
	case e := <-done:
		check(t, e)
	case <-time.After(3 * time.Second):
		t.Fatal("lost queue connection still active")
	}
	if err = mutate(ctx); !errors.Is(err, coherence.ErrQueueDestroyedOrReleased) {
		t.Fatalf("retired queue rebound: %v", err)
	}
	cache, err := coherence.GetNamedCache[string, int64](s, "unrelated")
	check(t, err)
	_, err = cache.Put(ctx, "live", 77)
	check(t, err)
	value, err := cache.Get(ctx, "live")
	check(t, err)
	if value == nil || *value != 77 || s.Capabilities().ExtendGeneration != 1 {
		t.Fatal("sibling cache disturbed")
	}
	step(command, false)
	s.Close()
	select {
	case e := <-cacheDone:
		check(t, e)
	case <-time.After(3 * time.Second):
		t.Fatal("cache connection still active")
	}
	t.Logf("Java verified %s before cancellation, uncertain result, no replay and sibling cache usable", command)
}
