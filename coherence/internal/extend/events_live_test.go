/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("event timed out")
		var zero T
		return zero
	}
}

func testEvents(t *testing.T, ctx context.Context, s, other *coherence.Session) {
	const name = "events"
	w, err := coherence.GetNamedCache[string, int32](other, name)
	check(t, err)
	defer w.Release()
	c, err := coherence.GetNamedCache[string, int32](s, name, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 20}))
	check(t, err)
	defer c.Release()
	_, err = w.Put(ctx, "key", 41)
	check(t, err)
	if v, e := c.Get(ctx, "key"); e != nil || v == nil || *v != 41 {
		t.Fatalf("warm: %v %v", v, e)
	}
	type event = coherence.MapEvent[string, int32]
	listener := func(out chan event) coherence.MapListener[string, int32] {
		return coherence.NewMapListener[string, int32]().OnAny(func(e event) { out <- e })
	}
	normal, one, two := make(chan event, 20), make(chan event, 20), make(chan event, 20)
	a, b, d := listener(normal), listener(one), listener(two)
	b.SetPriming()
	d.SetPriming()
	check(t, c.AddKeyListener(ctx, a, "key"))
	for _, p := range []struct {
		l  coherence.MapListener[string, int32]
		ch chan event
	}{{b, one}, {d, two}} {
		check(t, c.AddKeyListener(ctx, p.l, "key"))
		e := receive(t, p.ch)
		prime, _ := e.IsPriming()
		v, err := e.NewValue()
		if !prime || err != nil || v == nil || *v != 41 {
			t.Fatalf("prime %v %v %v", prime, v, err)
		}
	}
	check(t, c.RemoveKeyListener(ctx, d, "key"))
	view, err := coherence.NewContinuousQueryCache(ctx, c, filters.Always())
	check(t, err)
	defer view.Close()
	keys, err := coherence.NewContinuousKeySet(ctx, c, filters.Greater(extractors.Identity[int32](), int32(41)))
	check(t, err)
	defer keys.Close()
	if yes, e := keys.ContainsKey("key"); yes || e != nil {
		t.Fatalf("initial keys: %v %v", yes, e)
	}
	extracted, err := coherence.NewExtractedQueryCache(ctx, c, filters.Always(), extractors.Identity[int32]())
	check(t, err)
	defer extracted.Close()
	projected := make(chan coherence.ProjectedEvent[string, int32], 4)
	sub, err := coherence.ListenProjected(ctx, c, filters.Always(), extractors.Identity[int32](), func(p coherence.ProjectedEvent[string, int32], err error) {
		if err != nil {
			t.Errorf("projection: %v", err)
		}
		projected <- p
	})
	check(t, err)
	reader, err := coherence.NewNearReader(ctx, c)
	check(t, err)
	defer reader.Close()
	for range 2 {
		value, e := reader.Get(ctx, "key")
		if e != nil || value == nil || *value != 41 {
			t.Fatalf("reader: %v %v", value, e)
		}
	}
	if reader.Stats().GetCacheHits() == 0 {
		t.Fatal("reader did not cache")
	}
	_, err = w.Put(ctx, "key", 42)
	check(t, err)
	for _, ch := range []chan event{normal, one} {
		e := receive(t, ch)
		old, err := e.OldValue()
		prime, _ := e.IsPriming()
		value, valueErr := e.NewValue()
		if valueErr != nil || value == nil || *value != 42 {
			t.Fatalf("new value %v %v", value, valueErr)
		}
		if prime || err != nil || old == nil || *old != 41 {
			t.Fatalf("wrong old value or duplicate prime %v %v %v", old, prime, err)
		}
	}
	p := receive(t, projected)
	if p.Old == nil || *p.Old != 41 || p.New == nil || *p.New != 42 || p.Key != "key" || p.Expired == nil || *p.Expired {
		t.Fatalf("projected: %+v", p)
	}
	check(t, sub.Close(ctx))
	for deadline := time.Now().Add(5 * time.Second); ; {
		v, ok, e := view.Get("key")
		n, ne := c.Get(ctx, "key")
		present, _ := keys.ContainsKey("key")
		x, _, xe := extracted.Get("key")
		r, re := reader.Get(ctx, "key")
		if present && xe == nil && x != nil && *x == 42 && re == nil && r != nil && *r == 42 && ok && e == nil && v == 42 && ne == nil && n != nil && *n == 42 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("converge %v %v %v %v %v", v, ok, e, n, ne)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(normal) != 0 || len(one) != 0 {
		t.Fatal("transformed notification reached ordinary key owner")
	}
	if len(two) > 0 {
		t.Fatal("removed owner received update")
	}
	expires := make(chan event, 4)
	exp := listener(expires)
	check(t, c.AddKeyListener(ctx, exp, "short"))
	_, err = w.PutWithExpiry(ctx, "short", 17, 500*time.Millisecond)
	check(t, err)
	receive(t, expires)
	expired := receive(t, expires)
	if yes, e := expired.IsExpired(); e != nil || !yes || expired.Type() != coherence.EntryDeleted {
		t.Fatalf("expiry: %v %v %v", yes, e, expired.Type())
	}
	check(t, c.RemoveKeyListener(ctx, exp, "short"))
	life := make(chan coherence.MapLifecycleEventType, 10)
	c.AddLifecycleListener(coherence.NewMapLifecycleListener[string, int32]().OnAny(func(e coherence.MapLifecycleEvent[string, int32]) { life <- e.Type() }))
	generation := view.Status().Generation
	check(t, w.Truncate(ctx))
	if receive(t, life) != coherence.Truncated {
		t.Fatal("missing truncate")
	}
	if v, e := c.Get(ctx, "key"); v != nil || e != nil {
		t.Fatalf("stale after truncate %v %v", v, e)
	}
	for end := time.Now().Add(5 * time.Second); ; {
		if n, e := view.Size(); e == nil && n == 0 && view.Status().Generation > generation {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("view failed to rebuild after truncate: %+v", view.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	check(t, w.Destroy(ctx))
	if receive(t, life) != coherence.Destroyed {
		t.Fatal("missing destroy")
	}
	if receive(t, life) != coherence.Released {
		t.Fatal("missing release after destroy")
	}
	if _, e := c.Get(ctx, "key"); !errors.Is(e, coherence.ErrDestroyed) {
		t.Fatalf("destroyed alias: %v", e)
	}
	fresh, err := coherence.GetNamedCache[string, int32](s, name)
	check(t, err)
	defer fresh.Release()
	c.Release()
	if _, e := fresh.Put(ctx, "new", 43); e != nil {
		t.Fatalf("stale alias affected replacement: %v", e)
	}
	testPresentReader(t, ctx, fresh, other)
	t.Log("key owners, targeted priming, full old values, near, continuous view, truncate and destroy")
}

func observeRecovery(t *testing.T, ctx context.Context, watcher, writer *coherence.Session) func() {
	w, err := coherence.GetNamedCache[string, int32](writer, "events-recovery")
	check(t, err)
	_, err = w.Put(ctx, "keep", 1)
	check(t, err)
	c, err := coherence.GetNamedCache[string, int32](watcher, "events-recovery", coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10, InvalidationStrategy: coherence.ListenAllInvalidate}))
	check(t, err)
	type event = coherence.MapEvent[string, int32]
	active, removed := make(chan event, 10), make(chan event, 10)
	a := coherence.NewMapListener[string, int32]().OnAny(func(e event) { active <- e })
	b := coherence.NewMapListener[string, int32]().OnAny(func(e event) { removed <- e })
	a.SetPriming()
	b.SetPriming()
	check(t, c.AddKeyListener(ctx, a, "keep"))
	check(t, c.AddKeyListener(ctx, b, "keep"))
	receive(t, active)
	receive(t, removed)
	check(t, c.RemoveKeyListener(ctx, b, "keep"))
	v, err := c.Get(ctx, "keep")
	if err != nil || v == nil || *v != 1 {
		t.Fatalf("warm %v %v", v, err)
	}
	view, err := coherence.NewContinuousQueryCache(ctx, c, filters.Always(), coherence.WithViewRecovery(15*time.Second, 10))
	check(t, err)
	t.Cleanup(view.Close)
	return func() {
		e := receive(t, active)
		if p, _ := e.IsPriming(); !p {
			t.Fatalf("expected a recovery prime: %v", e)
		}
		_, err = w.Put(ctx, "keep", 2)
		check(t, err)
		e = receive(t, active)
		v, err := e.NewValue()
		if err != nil || v == nil || *v != 2 {
			t.Fatalf("restored event: %v %v", v, err)
		}
		for deadline := time.Now().Add(10 * time.Second); ; {
			x, ok, err := view.Get("keep")
			y, ne := c.Get(ctx, "keep")
			if ok && x == 2 && err == nil && ne == nil && y != nil && *y == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("failed restored view or near: %v %v %v %v", x, y, err, ne)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if len(removed) != 0 {
			t.Fatal("removed owner restored")
		}
		t.Log("mTLS recovery restored active priming owner, invalidated near data and rebuilt view")
	}
}

func testPresentReader(t *testing.T, ctx context.Context, c coherence.NamedCache[string, int32], other *coherence.Session) {
	w, err := coherence.GetNamedCache[string, int32](other, c.Name())
	check(t, err)
	defer w.Release()
	reader, err := coherence.NewNearReader(ctx, c, coherence.NearCacheOptions{HighUnits: 5, InvalidationStrategy: coherence.ListenPresent})
	check(t, err)
	defer reader.Close()
	for range 2 {
		v, e := reader.Get(ctx, "new")
		if e != nil || v == nil || *v != 43 {
			t.Fatalf("present reader: %v %v", v, e)
		}
	}
	if reader.Stats().GetCacheHits() != 1 {
		t.Fatal("missing present hit")
	}
	_, err = w.Put(ctx, "new", 44)
	check(t, err)
	for end := time.Now().Add(5 * time.Second); ; {
		v, e := reader.Get(ctx, "new")
		if e == nil && v != nil && *v == 44 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("stale reader: %v %v", v, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.Release()
	if !reader.Closed() {
		t.Fatal("reader survived release")
	}
}
