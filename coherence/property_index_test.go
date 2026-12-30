/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestPropertyIndexIsolation(t *testing.T) {
	c, g := localImage(t)
	c.bc.session.sessOpts = &SessionOptions{Format: "json"}
	commitValue(t, g, "7")
	one := 1
	parity := func(ctx context.Context, v *int) (*int, error) {
		// Exercise re-entrant reads outside the publication lock.
		if _, err := c.Size(); err != nil {
			return nil, err
		}
		if v == nil {
			return nil, nil
		}
		n := *v % 2
		return &n, nil
	}
	idx, err := IndexBy(t.Context(), c, parity, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	fail := errors.New("extractor failed")
	exact, err := IndexBy(t.Context(), c, func(_ context.Context, v *int) (*int, error) {
		if *v == 123 {
			return nil, fail
		}
		return v, nil
	}, 100)
	if err != nil {
		t.Fatal(err)
	}
	tiny, err := IndexBy(t.Context(), c, func(_ context.Context, v *int) (*int, error) { return v, nil }, 6)
	if err != nil {
		t.Fatal(err)
	}
	g.dirty[changeTestKey] = viewChange{}
	commitValue(t, g, "123")
	seven := 7
	if k, err := exact.Keys(&seven); err != nil || !slices.Equal(k, []string{"a"}) {
		t.Fatal(k, err)
	}
	delete(g.dirty, changeTestKey)
	commitValue(t, g, "123")
	if _, err := exact.Keys(&seven); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	if _, err := tiny.Keys(&seven); !errors.Is(err, ErrViewCapacity) {
		t.Fatal(err)
	}
	if k, err := idx.Keys(&one); err != nil || !slices.Equal(k, []string{"a"}) {
		t.Fatal(k, err)
	}
	for range 2 {
		rows, err := SelectRange(idx, nil, nil, true, true, func(_ string, n *int) bool {
			if *n != 123 {
				t.Fatalf("stale row %v", *n)
			}
			*n = 0
			return true
		})
		if err != nil || len(rows) != 1 || rows[0].Key != "a" {
			t.Fatal(rows, err)
		}
	}
	commitValue(t, g, "null")
	if k, err := idx.Keys(nil); err != nil || len(k) != 1 {
		t.Fatal(k, err)
	}
	if k, err := RangeKeys(idx, nil, nil, true, true); err != nil || len(k) != 0 {
		t.Fatal(k, err)
	}
	commitValue(t, g, "")
	if k, err := idx.Keys(nil); err != nil || len(k) != 0 {
		t.Fatal(k, err)
	}
	g.lost(errors.New("connection lost"))
	if _, err := idx.Keys(nil); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
	next := c.startGeneration()
	if err := next.reconcile(t.Context(), viewImage{rows: map[string]string{}}, false); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := IndexBy(t.Context(), c, parity, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close()
	commitValue(t, next, "5")
	if k, err := rebuilt.Keys(&one); err != nil || len(k) != 1 {
		t.Fatal(k, err)
	}
	if _, err := idx.Keys(&one); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
}

func TestIndexConstructionRace(t *testing.T) {
	c, g := localImage(t)
	c.bc.session.sessOpts = &SessionOptions{Format: "json"}
	commitValue(t, g, "1")
	_, err := IndexBy(t.Context(), c, func(_ context.Context, n *int) (*int, error) {
		commitValue(t, g, "2")
		return n, nil
	}, 20)
	if !errors.Is(err, ErrViewUnavailable) || len(c.indexes) != 0 {
		t.Fatal(err)
	}
	var sibling *ViewIndex[string, int, int]
	identity := func(_ context.Context, n *int) (*int, error) { return n, nil }
	first, err := IndexBy(t.Context(), c, func(ctx context.Context, n *int) (*int, error) {
		if *n == 3 {
			var err error
			sibling, err = IndexBy(ctx, c, identity, 20)
			if err != nil {
				t.Fatal(err)
			}
		}
		return n, nil
	}, 20)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	commitValue(t, g, "3")
	three := 3
	if sibling == nil {
		t.Fatal("missing sibling")
	}
	defer sibling.Close()
	if k, err := sibling.Keys(&three); err != nil || len(k) != 1 {
		t.Fatal(k, err)
	}
}
