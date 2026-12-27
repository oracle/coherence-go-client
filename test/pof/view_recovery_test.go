/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

type intView = coherence.ContinuousQueryCache[string, int32]

func (p *viewProxy) scan(t *testing.T) (viewCall, viewCall, viewCall) {
	t.Helper()
	remove := p.subscription(t, 0x14)
	remove.ack(t)
	up := p.subscription(t, 0x29)
	up.ack(t)
	scan, _ := p.query(t, 0)
	return remove, up, scan
}

func runningView(t *testing.T, options ...coherence.ViewOption) (*viewProxy, *intView, viewCall, viewCall) {
	t.Helper()
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "recover")
	if err != nil {
		t.Fatal(err)
	}
	done := createView(t.Context(), m, aboveTen(), options...)
	remove, up, scan := p.scan(t)
	scan.row(t, "a", "12")
	scan.ack(t)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(r.view.Close)
	return p, r.view, remove, up
}

func (c viewCall) lifecycle(t *testing.T, event v1.ResponseType) {
	t.Helper()
	if err := sendCacheResponse(c.stream, 0, &v1.NamedCacheResponse{CacheId: 1, Type: event}); err != nil {
		t.Fatal(err)
	}
}

func viewState(t *testing.T, v *intView, state coherence.ViewState) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for v.Status().State != state {
		if time.Now().After(deadline) {
			t.Fatalf("expected %s, got %+v", state, v.Status())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestViewLiveDeltas(t *testing.T) {
	p, v, remove, up := runningView(t)
	up.update(t, "a", "13")
	awaitView(t, v, map[string]int32{"a": 13})
	up.update(t, "a", "13")
	awaitView(t, v, map[string]int32{"a": 13})
	remove.update(t, "a", "")
	awaitView(t, v, map[string]int32{})
	up.update(t, "a", "")
	query, keys := p.query(t, 1)
	if keys[0] != "a" {
		t.Fatal(keys)
	}
	query.row(t, "a", "14")
	query.ack(t)
	awaitView(t, v, map[string]int32{"a": 14})
	if s := v.Status(); s.PendingKeys != 0 || s.PendingBytes != 0 || s.Bytes != 7 || s.ResyncCount != 0 || s.QueueHighWater != 1 {
		t.Fatal(s)
	}
}

func TestViewRedirtyDuringSecondChunk(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "chunked")
	if err != nil {
		t.Fatal(err)
	}
	done := createView(t.Context(), m, aboveTen(), coherence.WithViewDirtyKeys(258))
	_, up, scan := p.scan(t)
	for i := range 257 {
		scan.row(t, strconv.Itoa(i), "12")
	}
	scan.ack(t)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	v := r.view
	defer v.Close()
	up.update(t, "gate", "")
	gate, _ := p.query(t, 1)
	for i := range 257 {
		up.update(t, strconv.Itoa(i), "")
	}
	gate.ack(t)
	first, keys := p.query(t, 256)
	redirty := keys[0]
	first.row(t, redirty, "133")
	first.ack(t)
	second, _ := p.query(t, 1)
	up.update(t, redirty, "144")
	second.ack(t)
	final, keys := p.query(t, 1)
	if keys[0] != redirty {
		t.Fatal(keys)
	}
	if got, ok, err := v.Get(redirty); err != nil || !ok || got != 12 {
		t.Fatal(got, ok, err)
	}
	if status := v.Status(); status.QueueHighWater != 258 || status.PendingKeys != 1 || status.Entries != 1 || status.Bytes != len(redirty)+6 {
		t.Fatal(status)
	}
	final.row(t, redirty, "144")
	final.ack(t)
	awaitView(t, v, map[string]int32{redirty: 144})
}

func TestViewInterruptions(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "restarts")
	if err != nil {
		t.Fatal(err)
	}
	p.interrupt.Store(true)
	done := createView(t.Context(), m, aboveTen())
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x29).ack(t)
	_, up, scan := p.scan(t)
	scan.row(t, "a", "12")
	scan.ack(t)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	v := r.view
	defer v.Close()
	if status := v.Status(); status.Generation != 2 || status.ResyncCount != 0 {
		t.Fatal(status)
	}
	for round := uint64(1); round <= 3; round++ {
		p.interrupt.Store(true)
		up.update(t, "a", "")
		replacement := p.subscription(t, 0x14)
		if status := v.Status(); status.State != coherence.ViewRecovering || status.LastError == nil || status.Entries != 0 || status.Bytes != 0 {
			t.Fatal(status)
		}
		if _, _, err := v.Get("a"); !errors.Is(err, coherence.ErrViewUnavailable) {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		err := v.WaitReady(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		replacement.ack(t)
		p.subscription(t, 0x29).reject(t)
		_, next, load := p.scan(t)
		if next.listener.FilterId == up.listener.FilterId {
			t.Fatal("stale filter id reused")
		}
		load.row(t, "b", "15")
		load.ack(t)
		if err = v.WaitReady(t.Context()); err != nil {
			t.Fatal(err)
		}
		awaitView(t, v, map[string]int32{"b": 15})
		if status := v.Status(); status.ResyncCount != round || status.LastError == nil {
			t.Fatal(status)
		}
		up = next
	}
}

func TestViewGapRecovery(t *testing.T) {
	p, v, _, up := runningView(t, coherence.WithViewDirtyKeys(1), coherence.WithViewBufferBytes(8))
	up.update(t, "a", "")
	_, _ = p.query(t, 1)
	up.update(t, "b", "15")
	_, up, scan := p.scan(t)
	if !errors.Is(v.Status().LastError, coherence.ErrViewCapacity) {
		t.Fatal(v.Status())
	}
	scan.row(t, "b", "15")
	scan.ack(t)
	awaitView(t, v, map[string]int32{"b": 15})
	up.update(t, "b", "13333")
	_, up, scan = p.scan(t)
	if !errors.Is(v.Status().LastError, coherence.ErrViewCapacity) {
		t.Fatal(v.Status())
	}
	scan.ack(t)
	awaitView(t, v, map[string]int32{})
	// The queued key fits on its own, but the combined in-flight key
	// and staged repair would exceed the byte budget.
	up.update(t, "c", "")
	repair, _ := p.query(t, 1)
	repair.row(t, "c", "15")
	_, up, scan = p.scan(t)
	if !errors.Is(v.Status().LastError, coherence.ErrViewCapacity) {
		t.Fatal(v.Status())
	}
	scan.ack(t)
	awaitView(t, v, map[string]int32{})
	up.update(t, "c", "?")
	_, _, scan = p.scan(t)
	scan.row(t, "bad", "17")
	scan.reject(t)
	_, up, scan = p.scan(t)
	scan.ack(t)
	awaitView(t, v, map[string]int32{})
	up.lifecycle(t, v1.ResponseType_Truncated)
	_, up, scan = p.scan(t)
	scan.row(t, "d", "19")
	scan.ack(t)
	awaitView(t, v, map[string]int32{"d": 19})
	if s := v.Status(); s.ResyncCount != 5 || s.QueueHighWater != 1 {
		t.Fatal(s)
	}
	up.lifecycle(t, v1.ResponseType_Destroyed)
	viewState(t, v, coherence.ViewClosed)
	if err := v.WaitReady(t.Context()); !errors.Is(err, coherence.ErrViewClosed) {
		t.Fatal(err)
	}
}

func TestViewRecoveryLimits(t *testing.T) {
	t.Run("resident", func(t *testing.T) {
		p, v, _, up := runningView(t, coherence.WithViewCapacity(1, 100))
		up.update(t, "b", "13")
		_, _, scan := p.scan(t)
		scan.row(t, "a", "12")
		scan.row(t, "b", "13")
		viewState(t, v, coherence.ViewFailed)
		if _, err := v.Size(); !errors.Is(err, coherence.ErrViewCapacity) {
			t.Fatal(err)
		}
	})
	t.Run("attempts", func(t *testing.T) {
		p, v, _, up := runningView(t, coherence.WithViewRecovery(5*time.Second, 2))
		up.lifecycle(t, v1.ResponseType_Truncated)
		for range 2 {
			p.subscription(t, 0x14).reject(t)
		}
		viewState(t, v, coherence.ViewFailed)
		if s := v.Status(); s.Generation != 3 || s.ResyncCount != 0 || s.LastError == nil {
			t.Fatal(s)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		p, v, _, up := runningView(t, coherence.WithViewRecovery(200*time.Millisecond, 5))
		up.lifecycle(t, v1.ResponseType_Truncated)
		p.subscription(t, 0x14)
		viewState(t, v, coherence.ViewFailed)
		if err := v.WaitReady(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
	t.Run("close", func(t *testing.T) {
		p, v, _, up := runningView(t)
		up.lifecycle(t, v1.ResponseType_Truncated)
		_, _, scan := p.scan(t)
		v.Close()
		if _, err := v.Snapshot(); !errors.Is(err, coherence.ErrViewClosed) {
			t.Fatal(err)
		}
		select {
		case <-scan.stream.Context().Done():
		case <-time.After(time.Second):
			t.Fatal("recovery stream left running")
		}
	})
}

func TestViewVerification(t *testing.T) {
	p, v, _, up := runningView(t, coherence.WithViewVerification(100*time.Millisecond))
	verify, _ := p.query(t, 0)
	// A concurrent change makes the comparison inconclusive.
	up.update(t, "a", "14")
	verify.row(t, "a", "14")
	verify.ack(t)
	awaitView(t, v, map[string]int32{"a": 14})
	verify, _ = p.query(t, 0)
	verify.row(t, "a", "14")
	verify.ack(t)
	verify, _ = p.query(t, 0)
	if status := v.Status(); status.Generation != 1 || status.ResyncCount != 0 {
		t.Fatal(status)
	}
	// Simulate an otherwise undetected missed update.
	verify.row(t, "a", "15")
	verify.ack(t)
	_, _, load := p.scan(t)
	if _, err := v.Size(); !errors.Is(err, coherence.ErrViewUnavailable) {
		t.Fatal(err)
	}
	load.row(t, "a", "16")
	load.ack(t)
	awaitView(t, v, map[string]int32{"a": 16})
	if status := v.Status(); status.Generation != 2 || status.ResyncCount != 1 {
		t.Fatal(status)
	}
}

func TestTruncateDuringViewBootstrap(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedCache[string, int32](s, "truncate-bootstrap")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := createView(ctx, m, aboveTen())
	_, up, scan := p.scan(t)
	scan.row(t, "old", "12")
	up.lifecycle(t, v1.ResponseType_Truncated)
	_, _, replacement := p.scan(t)
	select {
	case result := <-done:
		t.Fatalf("published retired view: %+v", result)
	default:
	}
	replacement.row(t, "new", "13")
	replacement.ack(t)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		defer r.view.Close()
		awaitView(t, r.view, map[string]int32{"new": 13})
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
