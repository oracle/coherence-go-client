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

func TestCompoundIndexRanges(t *testing.T) {
	c, g := localImage(t)
	c.options.entries = 5
	c.bc.session.sessOpts = &SessionOptions{Format: "json"}
	a, b, d, e, n := "\x15\"a\"", "\x15\"b\"", "\x15\"d\"", "\x15\"e\"", "\x15\"n\""
	rows := map[string]string{a: "\x151", b: "\x152", d: "\x153", e: "\x151", n: "\x15null"}
	if err := g.commit(g.ctx, viewImage{rows: rows}, map[string]string{a: "", b: "", d: "", e: "", n: ""}); err != nil {
		t.Fatal(err)
	}
	words := []string{"", "\U00010000", "\ue000", "z"}
	label := func(_ context.Context, x *int) (*string, error) {
		if x == nil {
			return nil, nil
		}
		return &words[*x], nil
	}
	natural, err := IndexBy(t.Context(), c, label, 200)
	if err != nil {
		t.Fatal(err)
	}
	defer natural.Close()
	java, err := IndexByJavaString(t.Context(), c, label, 200)
	if err != nil {
		t.Fatal(err)
	}
	defer java.Close()
	value, err := IndexBy(t.Context(), c, func(_ context.Context, n *int) (*int, error) { return n, nil }, 200)
	if err != nil {
		t.Fatal(err)
	}
	defer value.Close()
	lo, hi := 1, 2
	selection := IndexRange(value, &lo, &hi, true, true)
	lo, hi = 2, 1
	for range 2 {
		if k, err := RangeKeys(natural, nil, &words[2], false, false); err != nil || !slices.Equal(k, []string{"d"}) {
			t.Fatal(k, err)
		}
		if k, err := RangeKeys(java, nil, &words[2], false, false); err != nil || !slices.Equal(k, []string{"d", "a", "e"}) {
			t.Fatal(k, err)
		}
		if k, err := RangeKeys(java, &words[1], nil, false, false); err != nil || !slices.Equal(k, []string{"b"}) {
			t.Fatal(k, err)
		}
		if k, err := RangeKeys(java, &words[2], &words[1], true, true); err != nil || len(k) != 0 {
			t.Fatal(k, err)
		}
		if k, err := java.Keys(nil); err != nil || !slices.Equal(k, []string{"n"}) {
			t.Fatal(k, err)
		}
		got, err := SelectIndexed(func(k string, v *int) bool {
			if _, err := c.Size(); err != nil {
				t.Fatal(err)
			}
			*v = 42
			return k != "e"
		}, IndexRange(java, nil, &words[2], false, false), selection)
		if err != nil || len(got) != 1 || got[0].Key != "a" || *got[0].Value != 42 {
			t.Fatal(got, err)
		}
	}
	if err := g.commit(g.ctx, viewImage{rows: map[string]string{a: "\x153"}}, map[string]string{a: "", e: ""}); err != nil {
		t.Fatal(err)
	}
	got, err := SelectIndexed(nil, selection, IndexRange(java, nil, nil, false, false))
	if err != nil || len(got) != 1 || got[0].Key != "b" {
		t.Fatal(got, err)
	}
	other, _ := localImage(t)
	other.bc.session.sessOpts = &SessionOptions{Format: "json"}
	another, err := IndexBy(t.Context(), other, label, 200)
	if err != nil {
		t.Fatal(err)
	}
	defer another.Close()
	if _, err := SelectIndexed(nil, selection, IndexRange(another, nil, nil, false, false)); err == nil {
		t.Fatal("mixed views")
	}
	if _, err := SelectIndexed(nil, selection, IndexCondition[string, int]{}); err == nil {
		t.Fatal("empty condition")
	}
	value.Close()
	if _, err := SelectIndexed(nil, selection); !errors.Is(err, ErrViewClosed) {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.dropIndexesLocked(ErrViewUnavailable)
	c.mu.Unlock()
	if _, err := SelectIndexed(nil, IndexRange(java, nil, nil, false, false)); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
}
