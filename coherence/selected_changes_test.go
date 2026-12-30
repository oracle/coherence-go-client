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
	"testing/synctest"
	"time"
)

func TestSelectionQueueLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g := localImage(t)
		rows := map[string]string{changeTestKey: "\x151", "\x15\"b\"": "\x152", "\x15\"c\"": "\x153"}
		if err := g.reconcile(t.Context(), viewImage{rows: rows, bytes: 18}, false); err != nil {
			t.Fatal(err)
		}
		limits := SelectionLimits{MaxStaged: 4, MaxStagedBytes: 18, MaxPending: 2, MaxBytes: 6}
		match := func(_ context.Context, k string, v *int) (bool, error) {
			_, _ = c.Size()
			*v = 99
			return k == "a", nil
		}
		next, stop := iter.Pull2(c.ChangesSelected(t.Context(), match, limits))
		defer stop()
		if n, err, _ := next(); err != nil || n.Key != "a" || *n.NewValue != 1 {
			t.Fatal(n, err)
		}
		if n, err, _ := next(); err != nil || n.Kind != ViewSynchronized {
			t.Fatal(n, err)
		}
		for _, adjust := range []func(*SelectionLimits){
			func(l *SelectionLimits) { l.MaxStaged-- },
			func(l *SelectionLimits) { l.MaxStagedBytes-- },
			func(l *SelectionLimits) { l.MaxBytes-- },
		} {
			test := limits
			adjust(&test)
			for n, err := range c.ChangesSelected(t.Context(), match, test) {
				if !errors.Is(err, ErrViewCapacity) {
					t.Fatal(n, err)
				}
			}
		}
		// Unselected changes do not fill the delivery queue.
		for i := 0; i < 8; i++ {
			key := "\x15\"b\""
			val := "\x151"
			if i%2 == 1 {
				val = "\x152"
			}
			if err := g.commit(g.ctx, viewImage{rows: map[string]string{key: val}}, map[string]string{key: ""}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		commitValue(t, g, "")
		if n, err, _ := next(); err != nil || n.Kind != ViewDelete || *n.OldValue != 1 {
			t.Fatal(n, err)
		}
		stop()
		synctest.Wait()
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.watchers) != 0 {
			t.Fatal("watcher retained")
		}
	})
}

func TestSelectionWithdrawal(t *testing.T) {
	c, g := localImage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	commitValue(t, g, "null")
	started := make(chan struct{})
	match := func(ctx context.Context, _ string, v *int) (bool, error) {
		if v == nil {
			return true, nil
		}
		if *v == 7 {
			close(started)
			<-ctx.Done()
			return false, ctx.Err()
		}
		return *v > 1, nil
	}
	limits := SelectionLimits{MaxStaged: 8, MaxStagedBytes: 256, MaxPending: 8, MaxBytes: 256}
	next, stop := iter.Pull2(c.ChangesSelected(ctx, match, limits))
	defer stop()
	check := func(kind ViewChangeKind) ViewChange[string, int] {
		t.Helper()
		n, err, ok := next()
		if err != nil || !ok || n.Kind != kind {
			t.Fatalf("want %s, got %v %v", kind, n, err)
		}
		return n
	}
	check(ViewInsert)
	check(ViewSynchronized)
	commitValue(t, g, "1")
	check(ViewDelete)
	commitValue(t, g, "2")
	check(ViewInsert)
	commitValue(t, g, "3")
	n := check(ViewUpdate)
	if *n.OldValue != 2 || *n.NewValue != 3 {
		t.Fatal(n)
	}
	commitValue(t, g, "4")
	commitValue(t, g, "7")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("worker stalled")
	}
	g.lost(errors.New("disconnect"))
	current := c.startGeneration()
	if err := current.reconcile(ctx, viewImage{rows: map[string]string{changeTestKey: "\x155"}, bytes: 6}, true); err != nil {
		t.Fatal(err)
	}
	if n := check(ViewReset); n.Generation != 1 {
		t.Fatal(n)
	}
	if n := check(ViewInsert); n.Generation != 2 || *n.NewValue != 5 {
		t.Fatal(n)
	}
	check(ViewSynchronized)
	cancel()
	if _, err, _ := next(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSelectionWorkerFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g := localImage(t)
		limits := SelectionLimits{MaxStaged: 8, MaxStagedBytes: 256, MaxPending: 1, MaxBytes: 128}
		next, stop := iter.Pull2(c.ChangesSelected(t.Context(), nil, limits))
		defer stop()
		if n, err, _ := next(); err != nil || n.Kind != ViewSynchronized {
			t.Fatal(n, err)
		}
		commitValue(t, g, "1")
		commitValue(t, g, "2")
		synctest.Wait()
		if _, err, _ := next(); !errors.Is(err, ErrViewCapacity) {
			t.Fatal(err)
		}
		fail := errors.New("predicate failed")
		nextErr, detach := iter.Pull2(c.ChangesSelected(t.Context(), func(context.Context, string, *int) (bool, error) { return false, fail }, limits))
		defer detach()
		if _, err, _ := nextErr(); !errors.Is(err, fail) {
			t.Fatal(err)
		}
		if size, err := c.Size(); err != nil || size != 1 {
			t.Fatal(size, err)
		}
	})
}
