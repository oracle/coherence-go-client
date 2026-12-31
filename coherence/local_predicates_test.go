/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"slices"
	"testing"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLocalPredicates(t *testing.T) {
	t.Run("compile", testLocalCompilation)
	t.Run("selection", testResidentSelection)
	t.Run("limits", testLocalLimits)
}

func testLocalCompilation(t *testing.T) {
	id := e.Identity[int64]()
	const hi int64 = 1 << 53
	operands := []int64{hi, hi + 1}
	selection := f.All(f.In(id, operands), f.BetweenExclusive(id, hi, hi+2), f.Not(f.Equal(id, hi)))
	test, err := f.CompileLocal[int64](selection)
	if err != nil {
		t.Fatal(err)
	}
	operands[1] = 0
	a, b := hi, hi+1
	if test(&a) || !test(&b) || test(nil) {
		t.Fatal("wide operand or null changed")
	}
	for _, tc := range []struct {
		filter            f.Filter
		null, left, right bool
	}{
		{f.All(), true, true, true},
		{f.Any(), false, false, false},
		{f.In(id, nil), false, false, false},
		{f.IsNotNil(id), false, true, true},
		{f.NotEqual(id, a), true, false, true},
		{f.Or(f.IsNil(id), f.Less(id, b)), true, true, false},
		{f.Xor(f.GreaterEqual(id, a), f.LessEqual(id, a)), false, false, true},
		{f.Any(f.Greater(id, b), f.Equal(id, b)), false, false, true},
	} {
		check, err := f.CompileLocal[int64](tc.filter)
		if err != nil || check(nil) != tc.null || check(&a) != tc.left || check(&b) != tc.right {
			t.Errorf("%T: %v", tc.filter, err)
		}
	}
}

func testLocalLimits(t *testing.T) {
	id := e.Identity[int32]()
	deep := f.Always()
	for range 63 {
		deep = f.Not(deep)
	}
	if _, err := f.CompileLocal[int32](deep); err != nil {
		t.Fatal(err)
	}
	var wide f.Filter = f.Always()
	for range 16 {
		wide = f.All(wide, wide)
	}
	for _, bad := range []f.Filter{nil, f.Not(nil), f.Not(deep), wide, f.In(id, make([]int32, 65536)), f.Equal[int32](nil, 7), f.Equal(e.Key[int32](), 7), f.Equal(e.Identity[int64](), 7), f.Equal(e.Extract[int32]("price"), 7), f.Any(f.Always(), f.Present()), f.Always().AssociatedWith("a")} {
		if _, err := f.CompileLocal[int32](bad); err == nil {
			t.Errorf("accepted %T", bad)
		}
	}
	if _, err := f.CompileLocal[string](f.Equal(e.Identity[string](), "\xff")); err == nil {
		t.Fatal("invalid UTF-8")
	}
	var missing *ContinuousQueryCache[string, int32]
	if _, err := SelectLocal(missing, f.Always(), true); err == nil {
		t.Fatal("nil view")
	}
}

func testResidentSelection(t *testing.T) {
	// A committed local image with no source or RPC client.
	codec := NewSerializer[string]("json")
	view := &ContinuousQueryCache[string, string]{
		bc: &baseClient[string, string]{keySerializer: codec, valueSerializer: codec},
		image: viewImage{rows: map[string]string{
			"\x15\"n\"": "\x15null",
			"\x15\"z\"": "\x15\"\U00010000\"",
			"\x15\"a\"": "\x15\"\U00010000\"",
			"\x15\"b\"": "\x15\"\ue000\"",
		}},
	}
	view.status.State = ViewReady
	projected := &ProjectedQueryCache[string, string, string]{view: view, codec: codec}
	for _, v := range []LocalValueView[string, string]{view, projected} {
		for asc, want := range map[bool][]string{true: {"n", "a", "z", "b"}, false: {"b", "a", "z", "n"}} {
			rows, err := SelectLocal(v, f.Always(), asc)
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for _, r := range rows {
				keys = append(keys, r.Key)
				if r.Value != nil {
					*r.Value = "changed"
				}
			}
			if !slices.Equal(want, keys) {
				t.Fatal(keys)
			}
		}
		rows, err := SelectLocal(v, f.Less(e.Identity[string](), "\ue000"), true)
		if err != nil || len(rows) != 2 || rows[0].Key != "a" || rows[1].Key != "z" {
			t.Fatal(rows, err)
		}
		if _, err := SelectLocal(v, f.Like(e.Identity[string](), "ignored", false), true); err == nil {
			t.Fatal("unsupported predicate")
		}
	}
	view.status.State = ViewClosed
	if _, err := SelectLocal(view, f.Always(), true); !errors.Is(err, ErrViewClosed) {
		t.Fatal(err)
	}
}
