/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"math"
	"slices"
	"testing"
)

func TestLocalViewSelect(t *testing.T) {
	c, g := localImage(t)
	commitValue(t, g, "42")
	keys := ContinuousKeySet[string, int]{view: c}
	got, err := keys.Select(func(key string) bool { return key == "a" })
	if err != nil || !slices.Equal(got, []string{"a"}) {
		t.Fatal(got, err)
	}
	rows, err := c.Select(func(key string, value *int) bool {
		if key != "a" || *value != 42 {
			t.Fatal(key, value)
		}
		// Use the same view from the callback. The selection must see
		// one image even if the next repair commits before it returns.
		commitValue(t, g, "null")
		return true
	})
	if err != nil || len(rows) != 1 || *rows[0].Value != 42 {
		t.Fatal(rows, err)
	}
	rows, err = c.Select(func(_ string, value *int) bool { return value == nil })
	if err != nil || len(rows) != 1 || rows[0].Value != nil {
		t.Fatal(rows, err)
	}
	commitValue(t, g, "17")
	v := ProjectedQueryCache[string, int, int]{view: c, codec: c.bc.valueSerializer}
	rows, err = v.Select(nil)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	*rows[0].Value = 9
	if n, ok, err := v.Get("a"); err != nil || !ok || *n != 17 {
		t.Fatal(n, ok, err)
	}
	g.lost(errors.New("gap"))
	if rows, err = c.Select(nil); rows != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(rows, err)
	}
	if got, err = keys.Select(nil); got != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(got, err)
	}
	if rows, err = v.Select(nil); rows != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(rows, err)
	}
}

type rankCodec struct {
	Serializer[int]
	calls int
	hook  func()
}

func (c *rankCodec) Deserialize(frame []byte) (*int, error) {
	c.calls++
	if hook := c.hook; hook != nil {
		c.hook = nil
		hook()
	}
	return c.Serializer.Deserialize(frame)
}

func TestRangeKeys(t *testing.T) {
	c, g := localImage(t)
	codec := &rankCodec{Serializer: c.bc.valueSerializer}
	v := ProjectedQueryCache[string, int, int]{view: c, codec: codec}
	put := func(key, value string) {
		key = "\x15\"" + key + "\""
		stage := viewImage{rows: map[string]string{key: "\x15" + value}}
		if err := g.commit(g.ctx, stage, map[string]string{key: key}); err != nil {
			t.Fatal(err)
		}
	}
	put("a", "2")
	put("b", "10")
	put("c", "2")
	put("n", "null")
	idx, err := v.Index(128)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	two, ten := 2, 10
	check := func(lower, upper *int, incL, incU bool, want ...string) {
		t.Helper()
		got, err := RangeKeys(idx, lower, upper, incL, incU)
		if len(got) > 1 && (got[0] == "a" || got[0] == "c") && (got[1] == "a" || got[1] == "c") {
			slices.Sort(got[:2])
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %q %v, want %q", got, err, want)
		}
	}
	check(nil, nil, false, false, "a", "c", "b")
	check(&two, &ten, true, false, "a", "c")
	check(&two, &ten, false, true, "b")
	check(&two, &ten, false, false)
	check(&two, &two, true, true, "a", "c")
	check(&ten, &two, true, true)
	if codec.calls != 3 {
		t.Fatalf("decoded %d projected buckets, want three", codec.calls)
	}
	put("n", "-7")
	check(nil, &two, false, false, "n")
	put("c", "11")
	check(&two, nil, false, false, "b", "c")
	g.dirty[changeTestKey] = viewChange{}
	put("a", "12")
	check(&two, &two, true, true, "a")
	delete(g.dirty, changeTestKey)
	put("a", "12")
	// The codec can reenter without a lock. A late directory build
	// must never replace a newer ordering.
	codec.hook = func() { put("a", "-8") }
	check(&ten, nil, true, false, "b", "c", "a")
	check(nil, nil, false, false, "a", "n", "b", "c")
	g.lost(errors.New("gap"))
	if got, err := RangeKeys(idx, nil, nil, false, false); got != nil || !errors.Is(err, ErrViewUnavailable) || idx.index.order != nil {
		t.Fatal(got, err)
	}
}

func TestRangeKeyRanks(t *testing.T) {
	c, g := localImage(t)
	v := ProjectedQueryCache[string, int, float64]{view: c, codec: NewSerializer[float64]("pof")}
	for key, value := range map[string]float64{"a": math.NaN(), "b": 0, "c": math.Copysign(0, -1), "d": 1} {
		frame, err := projectionBytes(v.codec, &value)
		if err != nil {
			t.Fatal(err)
		}
		k := "\x15\"" + key + "\""
		if err = g.commit(g.ctx, viewImage{rows: map[string]string{k: string(frame)}}, map[string]string{k: k}); err != nil {
			t.Fatal(err)
		}
	}
	idx, err := v.Index(128)
	if err != nil {
		t.Fatal(err)
	}
	zero := 0.0
	keys, err := RangeKeys(idx, &zero, &zero, true, true)
	slices.Sort(keys)
	if err != nil || !slices.Equal(keys, []string{"b", "c"}) {
		t.Fatal(keys, err)
	}
	keys, err = RangeKeys(idx, nil, &zero, true, false)
	if err != nil || !slices.Equal(keys, []string{"a"}) {
		t.Fatal(keys, err)
	}
	if keys, err = idx.Keys(&zero); err != nil || !slices.Equal(keys, []string{"b"}) {
		t.Fatal(keys, err)
	}
	idx.Close()
	if keys, err = RangeKeys(idx, nil, nil, true, true); !errors.Is(err, ErrViewClosed) {
		t.Fatal(keys, err)
	}
}

func TestLocalViewGetAll(t *testing.T) {
	c, g := localImage(t)
	commitValue(t, g, "42")
	const b = "\x15\"b\""
	c.image.rows[b] = "\x15null"
	c.image.rows["\x15\"bad\""] = "malformed"
	codec := &rankCodec{Serializer: c.bc.valueSerializer, hook: func() {
		// Decoding the first value must not observe a second value committed later.
		commitValue(t, g, "86")
	}}
	v := ProjectedQueryCache[string, int, int]{view: c, codec: codec}
	rows, err := v.GetAll([]string{"b", "missing", "a", "b", "a"})
	if err != nil || len(rows) != 2 || rows[0].Key != "b" || rows[0].Value != nil || rows[1].Key != "a" || rows[1].Value == nil || *rows[1].Value != 42 || codec.calls != 2 {
		t.Fatal(rows, err, codec.calls)
	}
	*rows[1].Value = 4
	latest, err := c.GetAll([]string{"a"})
	if err != nil || len(latest) != 1 || latest[0].Value == nil || *latest[0].Value != 86 {
		t.Fatal(latest, err)
	}
	if result, err := c.GetAll([]string{"a", "bad"}); result != nil || err == nil {
		t.Fatal(result, err)
	}
	if result, err := c.GetAll(nil); len(result) != 0 || err != nil {
		t.Fatal(result, err)
	}
	g.lost(errors.New("gap"))
	if result, err := v.GetAll(nil); result != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(result, err)
	}
}
