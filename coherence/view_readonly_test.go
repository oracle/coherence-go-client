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
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestViewReadOnly(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c}
	alias := *w
	proposed := &ProposedQueryCache[string, string]{writer: &alias, unguarded: true, accept: func(string) bool { t.Fatal("proposal checked after transition"); return true }}
	if proposed.IsReadOnly() {
		t.Fatal("new writer is read-only")
	}
	ctx := t.Context()
	done := make(chan error, 1)
	go func() {
		ok, err := w.Put(ctx, "k", "first")
		if err == nil && !ok {
			err = errors.New("admitted write was rejected")
		}
		done <- err
	}()
	call := receiveListener(t, calls)
	proposed.MakeReadOnly()
	w.MakeReadOnly()
	if !alias.IsReadOnly() || !proposed.IsReadOnly() {
		t.Fatal("transition not shared")
	}
	if err := call.row([]byte("\x15\"k\""), []byte("\x15[true,null]")); err != nil {
		t.Fatal(err)
	}
	call.send(t, "ack")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	check := func(_ any, err error) {
		t.Helper()
		if !errors.Is(err, ErrViewReadOnly) {
			t.Fatalf("expected read-only, got %v", err)
		}
	}
	rows := []Entry[string, string]{{Key: "k", Value: "second"}}
	check(w.Put(ctx, "k", "second"))
	check(alias.PutAll(ctx, rows))
	check(alias.Remove(ctx, "k"))
	check(w.PutReturning(ctx, "k", "second"))
	check(w.PutReturningWithExpiry(ctx, "k", "second", time.Minute))
	check(w.RemoveReturning(ctx, "k"))
	check(nil, w.Clear(ctx))
	check(InvokeView[string, string, bool](ctx, w, "k", processors.Nop()))
	check(InvokeViewKeys[string, string, bool](ctx, &alias, []string{"k"}, processors.Nop()))
	check(InvokeViewFilter[string, string, bool](ctx, w, filters.Always(), processors.Nop()))
	check(proposed.PutWithExpiry(ctx, "k", "second", time.Minute))
	check(proposed.PutAll(ctx, rows))
	check(proposed.PutReturning(ctx, "k", "second"))
	check(proposed.RemoveReturning(ctx, "k"))
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if _, err := w.Put(cancelled, "k", "bad"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	c.active.lost(errors.New("gap"))
	c.startGeneration()
	c.mu.Lock()
	c.status.State = ViewReady
	c.mu.Unlock()
	check(alias.Put(ctx, "k", "after reload"))
	if _, err := c.admitSource(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-calls:
		t.Fatal("dispatched after transition")
	default:
	}
}

func TestReadOnlyDuringPreflight(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c}
	p := &ProposedQueryCache[string, string]{writer: w, guard: c.predicate, accept: func(string) bool {
		w.MakeReadOnly()
		return true
	}}
	if ok, err := p.Put(t.Context(), "k", "v"); ok || !errors.Is(err, ErrViewReadOnly) {
		t.Fatal(ok, err)
	}
	select {
	case <-calls:
		t.Fatal("preflight crossed transition")
	default:
	}
}
