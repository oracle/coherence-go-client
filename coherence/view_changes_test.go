/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"
)

func localImage(t *testing.T) (*ContinuousQueryCache[string, int], *viewGeneration[string, int]) {
	t.Helper()
	life, stop := context.WithCancelCause(t.Context())
	t.Cleanup(func() { stop(nil) })
	c := &ContinuousQueryCache[string, int]{life: life, stop: stop, changed: make(chan struct{}),
		bc:      &baseClient[string, int]{session: &Session{}, keySerializer: NewSerializer[string]("json"), valueSerializer: NewSerializer[int]("json")},
		options: viewOptions{entries: 4, bytes: 1024, dirty: 4, buffer: 1024}}
	g := c.startGeneration()
	if err := g.reconcile(t.Context(), viewImage{rows: make(map[string]string)}, false); err != nil {
		t.Fatal(err)
	}
	return c, g
}

const changeTestKey = "\x15\"a\""

func commitValue(t *testing.T, g *viewGeneration[string, int], value string) {
	t.Helper()
	stage := viewImage{rows: make(map[string]string)}
	if value != "" {
		stage.rows[changeTestKey] = "\x15" + value
	}
	if err := g.commit(g.ctx, stage, map[string]string{changeTestKey: changeTestKey}); err != nil {
		t.Fatal(err)
	}
}

func TestViewChanges(t *testing.T) {
	c, g := localImage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	commitValue(t, g, "null")
	next, stop := iter.Pull2(c.Changes(ctx, 4, 64))
	defer stop()
	check := func(kind ViewChangeKind, gen uint64) ViewChange[string, int] {
		t.Helper()
		n, err, ok := next()
		if !ok || err != nil || n.Kind != kind || n.Generation != gen {
			t.Fatalf("wanted %s on %d, got %+v %v", kind, gen, n, err)
		}
		return n
	}
	if n := check(ViewInsert, 1); n.Key != "a" || n.NewValue != nil {
		t.Fatal(n)
	}
	check(ViewSynchronized, 1)
	commitValue(t, g, "1")
	commitValue(t, g, "1")
	commitValue(t, g, "2")
	n := check(ViewUpdate, 1)
	if n.OldValue != nil || *n.NewValue != 1 {
		t.Fatal(n)
	}
	*n.NewValue = 99
	n = check(ViewUpdate, 1)
	if *n.OldValue != 1 || *n.NewValue != 2 {
		t.Fatal(n)
	}
	commitValue(t, g, "")
	if n = check(ViewDelete, 1); *n.OldValue != 2 || n.NewValue != nil {
		t.Fatal(n)
	}
	commitValue(t, g, "3") // queued, then lost with this generation
	g.lost(errors.New("disconnect"))
	current := c.startGeneration()
	if err := current.reconcile(ctx, viewImage{rows: map[string]string{changeTestKey: "\x154"}, bytes: 6}, true); err != nil {
		t.Fatal(err)
	}
	check(ViewReset, 1)
	if n = check(ViewInsert, 2); *n.NewValue != 4 {
		t.Fatal(n)
	}
	check(ViewSynchronized, 2)
	c.terminate(ViewClosed, ErrReleased)
	if _, err, ok := next(); !ok || !errors.Is(err, ErrReleased) {
		t.Fatal(err)
	}
	if _, _, ok := next(); ok {
		t.Fatal("extra event after close")
	}
}

func TestViewChangesIsolation(t *testing.T) {
	c, g := localImage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	slow, stop := iter.Pull2(c.Changes(ctx, 1, 24))
	defer stop()
	if n, err, _ := slow(); err != nil || n.Kind != ViewSynchronized {
		t.Fatal(n, err)
	}
	for n, err := range c.Changes(ctx, 3, 32) {
		if err != nil {
			t.Fatal(err)
		}
		if n.Kind == ViewSynchronized {
			commitValue(t, g, "5")
			commitValue(t, g, "6")
		} else {
			if n.Kind != ViewInsert || *n.NewValue != 5 {
				t.Fatal(n)
			}
			if v, ok, err := c.Get("a"); !ok || err != nil || v != 6 {
				t.Fatal(v, err)
			}
			break
		}
	}
	if _, err, ok := slow(); !ok || !errors.Is(err, ErrViewCapacity) {
		t.Fatal(ok, err)
	}
	stop()
	for _, err := range c.Changes(ctx, 4, 5) {
		if !errors.Is(err, ErrViewCapacity) {
			t.Fatal(err)
		}
	}
	cause := errors.New("stop watching")
	sub, abort := context.WithCancelCause(ctx)
	defer abort(nil)
	next, detach := iter.Pull2(c.Changes(sub, 4, 24))
	defer detach()
	if n, err, _ := next(); err != nil || n.Kind != ViewInsert {
		t.Fatal(n, err)
	}
	abort(cause)
	if _, err, ok := next(); !ok || !errors.Is(err, cause) {
		t.Fatal(ok, err)
	}
	detach()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.watchers) != 0 {
		t.Fatal("retained listeners", len(c.watchers))
	}
}
