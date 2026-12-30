/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"context"
	"errors"
	"iter"
	"testing"
	"time"
)

func TestSelectedChanges(t *testing.T) {
	c, g := localImage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	commitValue(t, g, "null")
	match := func(_ string, v *int) bool {
		_, _ = c.Size()
		if v == nil {
			return true
		}
		n := *v
		*v = 99
		return n >= 2
	}
	next, stop := iter.Pull2(c.ChangesWhere(ctx, match, 8, 256))
	defer stop()
	check := func(kind ViewChangeKind, gen uint64) ViewChange[string, int] {
		t.Helper()
		n, err, ok := next()
		if err != nil || !ok || n.Kind != kind || n.Generation != gen {
			t.Fatalf("%v %v, wanted %s generation %d", n, err, kind, gen)
		}
		return n
	}
	if check(ViewInsert, 1).NewValue != nil {
		t.Fatal("expected mapped null")
	}
	check(ViewSynchronized, 1)
	commitValue(t, g, "1")
	if n := check(ViewDelete, 1); n.NewValue != nil || n.OldValue != nil {
		t.Fatal(n)
	}
	commitValue(t, g, "0")
	commitValue(t, g, "2")
	if n := check(ViewInsert, 1); n.OldValue != nil || *n.NewValue != 2 {
		t.Fatal(n)
	}
	commitValue(t, g, "3")
	if n := check(ViewUpdate, 1); *n.OldValue != 2 || *n.NewValue != 3 {
		t.Fatal(n)
	}
	commitValue(t, g, "4")
	g.lost(errors.New("disconnect"))
	current := c.startGeneration()
	if err := current.reconcile(ctx, viewImage{rows: map[string]string{changeTestKey: "\x151"}, bytes: 6}, true); err != nil {
		t.Fatal(err)
	}
	check(ViewReset, 1)
	check(ViewSynchronized, 2)
	cancel()
	if _, err, _ := next(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestLocalSourceIndexAndOrdering(t *testing.T) {
	c, g := localImage(t)
	rows := map[string]string{changeTestKey: "\x153", "\x15\"b\"": "\x153", "\x15\"c\"": "\x151", "\x15\"d\"": "\x15null"}
	if err := g.commit(g.ctx, viewImage{rows: rows}, map[string]string{changeTestKey: "", "\x15\"b\"": "", "\x15\"c\"": "", "\x15\"d\"": ""}); err != nil {
		t.Fatal(err)
	}
	index, err := c.Index(1024)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	if keys, err := index.Keys(nil); err != nil || len(keys) != 1 || keys[0] != "d" {
		t.Fatal(keys, err)
	}
	if keys, err := RangeKeys(index, nil, nil, false, false); err != nil || len(keys) != 3 || keys[0] != "c" {
		t.Fatal(keys, err)
	}
	got, err := c.SelectOrdered(func(_ string, v *int) bool { return v != nil }, func(a, b Entry[string, *int]) int { _, _ = c.Size(); return cmp.Compare(*a.Value, *b.Value) })
	if err != nil || len(got) != 3 || got[0].Key != "c" || got[1].Key != "a" || got[2].Key != "b" {
		t.Fatal(got, err)
	}
	next, stop := iter.Pull2(c.ChangesForKey(t.Context(), "c", 2, 12))
	defer stop()
	if n, err, _ := next(); err != nil || n.Key != "c" || *n.NewValue != 1 {
		t.Fatal(n, err)
	}
	if n, err, _ := next(); err != nil || n.Kind != ViewSynchronized {
		t.Fatal(n, err)
	}
	g.lost(errors.New("gap"))
	if _, err := index.Keys(nil); err == nil {
		t.Fatal("stale index")
	}
}
