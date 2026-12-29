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
)

func TestViewIndex(t *testing.T) {
	c, g := localImage(t)
	v := &ProjectedQueryCache[string, int, any]{view: c, codec: NewSerializer[any]("pof")}
	one, long := any(int32(1)), any(int64(1))
	commit := func(key string, value *any) {
		t.Helper()
		k := "\x15\"" + key + "\""
		data, err := projectionBytes(v.codec, value)
		if err != nil {
			t.Fatal(err)
		}
		stage := viewImage{rows: map[string]string{k: string(data)}}
		if err = g.commit(g.ctx, stage, map[string]string{k: k}); err != nil {
			t.Fatal(err)
		}
	}
	commit("a", &one)
	commit("b", &long)
	commit("c", &one)
	commit("n", nil)
	size := c.Status().Bytes
	if _, err := v.Index(size - 1); !errors.Is(err, ErrViewCapacity) {
		t.Fatal(err)
	}
	small, err := v.Index(size)
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	idx, err := v.Index(512)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	check := func(value *any, want ...string) {
		t.Helper()
		got, err := idx.Keys(value)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
		// Compare against an independent scan of the committed image.
		rows, err := v.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var scanned []string
		for _, e := range rows {
			if (value == nil && e.Value == nil) || (value != nil && e.Value != nil && *value == *e.Value) {
				scanned = append(scanned, e.Key)
			}
		}
		slices.Sort(scanned)
		if !slices.Equal(scanned, got) {
			t.Fatalf("scan %v, index %v", scanned, got)
		}
	}
	check(&one, "a", "c")
	check(&long, "b")
	check(nil, "n")
	commit("n", &one)
	if _, err = small.Keys(nil); !errors.Is(err, ErrViewCapacity) {
		t.Fatal(err)
	}
	check(&one, "a", "c", "n")
	check(nil)
	commit("a", &long)
	check(&long, "a", "b")
	if err = g.commit(g.ctx, viewImage{}, map[string]string{changeTestKey: changeTestKey}); err != nil {
		t.Fatal(err)
	}
	check(&long, "b")
	idx.Close()
	if _, err = idx.Keys(&long); !errors.Is(err, ErrViewClosed) {
		t.Fatal(err)
	}
	if c.Status().Entries != 3 || len(c.indexes) != 0 {
		t.Fatal(c.Status())
	}
}

func TestViewIndexRepair(t *testing.T) {
	c, g := localImage(t)
	v := &ProjectedQueryCache[string, int, int]{view: c, codec: c.bc.valueSerializer}
	commitValue(t, g, "7")
	idx, err := v.Index(128)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	g.dirty[changeTestKey] = viewChange{}
	commitValue(t, g, "8")
	seven, eight := 7, 8
	if rows, err := idx.Keys(&seven); err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if rows, err := idx.Keys(&eight); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	delete(g.dirty, changeTestKey)
	commitValue(t, g, "8")
	if rows, err := idx.Keys(&eight); err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	g.lost(errors.New("interrupted"))
	if _, err := idx.Keys(&eight); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
	if _, err := v.Index(128); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
}
