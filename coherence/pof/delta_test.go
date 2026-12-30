/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestStructuralMapEdits(t *testing.T) {
	key := editFrame(t, "extra")
	value := editFrame(t, int64(42))
	for _, decl := range []UniformType{0, UniformLong} {
		raw := editFrame(t, UniformMap{UniformString, decl, Map{{"a", int64(1)}}})
		added, err := raw.InsertMapValue(key, value)
		if err != nil {
			t.Fatal(err)
		}
		want := editFrame(t, UniformMap{UniformString, decl, Map{{"a", int64(1)}, {"extra", int64(42)}}})
		if !bytes.Equal(added.Bytes(), want.Bytes()) {
			t.Fatal("declaration or sibling changed")
		}
		if _, err = added.InsertMapValue(key, value); err == nil {
			t.Fatal("duplicate key")
		}
		if _, err = added.InsertMapValue(value, key); err == nil {
			t.Fatal("wrong key declaration")
		}
		if decl != 0 {
			if _, err = raw.InsertMapValue(key, editFrame(t, int32(42))); err == nil {
				t.Fatal("wrong value declaration")
			}
		}
		back, err := added.WithoutMapKey(key)
		if err != nil || !bytes.Equal(back.Bytes(), raw.Bytes()) {
			t.Fatal(err)
		}
		missing, err := back.WithoutMapKey(key)
		if err != nil || !bytes.Equal(missing.Bytes(), raw.Bytes()) {
			t.Fatal(err)
		}
	}
	ambiguous, err := NewRawValue(fromHex(t, "155b02410164410164"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ambiguous.InsertMapValue(key, value); err == nil {
		t.Fatal("retained duplicate key")
	}
	if _, err = ambiguous.WithoutMapKey(editFrame(t, int32(1))); err == nil {
		t.Fatal("ambiguous removal")
	}
}

func TestMapChangeSize(t *testing.T) {
	entries := make(Map, 63)
	for i := range entries {
		entries[i] = MapEntry{int32(i), int32(i)}
	}
	base := editFrame(t, entries)
	key := editFrame(t, int64(1))
	added, err := base.InsertMapValue(key, editFrame(t, nil))
	if err != nil {
		t.Fatal(err)
	}
	want := editFrame(t, append(entries, MapEntry{int64(1), nil}))
	if !bytes.Equal(added.Bytes(), want.Bytes()) {
		t.Fatal("count expansion or numeric width")
	}
	original, err := added.WithoutMapKey(key)
	if err != nil || !bytes.Equal(original.Bytes(), base.Bytes()) {
		t.Fatal(err)
	}
	var nested any = int32(3)
	for range maxDepth - 1 {
		nested = []any{nested}
	}
	deep := editFrame(t, nested)
	if _, err = base.InsertMapValue(key, deep); !errors.Is(err, errLimit) {
		t.Fatal("expected combined depth limit", err)
	}
}

func TestApplyBinaryChanges(t *testing.T) {
	a := editFrame(t, strings.Repeat("old", 100)+"!")
	b := editFrame(t, strings.Repeat("old", 100)+"?")
	diff, err := a.ExtractDelta(b)
	if err != nil || len(diff) >= len(b.frame) || diff[0] != deltaDiff {
		t.Fatalf("%x %v", diff, err)
	}
	for _, tc := range []struct {
		delta []byte
		want  RawValue
	}{
		{diff, b}, {b.Bytes(), b}, {append([]byte{deltaReplace}, b.Bytes()...), b}, {nil, a},
	} {
		got, err := a.ApplyDelta(tc.delta)
		if err != nil || !bytes.Equal(got.frame, tc.want.frame) {
			t.Fatal(err)
		}
	}
	if d, err := a.ExtractDelta(a); d != nil || err != nil {
		t.Fatal(d, err)
	}
	tiny := editFrame(t, nil)
	d, err := a.ExtractDelta(tiny)
	if err != nil || !bytes.Equal(d, tiny.frame) {
		t.Fatal(d, err)
	}
	graph, err := EncodeGraph(&UserType{TypeID: 10010})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = graph.ExtractDelta(a); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{
		{}, {0xf6}, {0xf5}, {0xf4}, {0xf4, 0}, {0xf4, 3}, {0xf4, 1, 0x40, 1, 3},
		{0xf4, 1, 0, 0x40, 3}, {0xf4, 1, 0, 1, 3}, {0xf4, 2, 7, 1}, {0xf4, 1, 0, 2},
		{0xf4, 1, 0, 0x80, 0, 3}, {0xf4, 1, 0, 0xff, 0xff, 0x7f, 3}, append(bytes.Clone(diff), 0), graph.Bytes(),
	} {
		if _, err = a.ApplyDelta(bad); err == nil {
			t.Fatalf("accepted %x", bad)
		}
	}
}

func TestUniformRecordMapMembership(t *testing.T) {
	const id = 10012
	key := UserType{TypeID: id, Fields: []Field{{0, "A"}}}
	value := BigDecimal{Unscaled: BigIntegerOf(77), Scale: 1, Bits: 128}
	empty := editFrame(t, UniformMap{id, UniformDecimal128, Map{}})
	added, err := empty.InsertMapValue(editFrame(t, key), editFrame(t, value))
	want := editFrame(t, UniformMap{id, UniformDecimal128, Map{{key, value}}})
	if err != nil || !bytes.Equal(added.frame, want.frame) {
		t.Fatalf("insert: %x %v", added.frame, err)
	}
	back, err := added.WithoutMapKey(editFrame(t, key))
	if err != nil || !bytes.Equal(back.frame, empty.frame) {
		t.Fatalf("remove: %x %v", back.frame, err)
	}
}

func TestDeltaResourceLimits(t *testing.T) {
	base := editFrame(t, strings.Repeat("a", 1024))
	// A tiny patch can copy many references to the same base. Check
	// growth incrementally without having to allocate a huge input.
	blocks := extractBlock(nil, 0, len(base.frame))
	repeated := append([]byte{deltaDiff}, bytes.Repeat(blocks, (maxBytes+1)/len(base.frame)+1)...)
	if _, err := base.ApplyDelta(append(repeated, deltaEnd)); !errors.Is(err, errLimit) {
		t.Fatal(err)
	}
	repeated = append([]byte{deltaDiff}, bytes.Repeat(extractBlock(nil, 0, 1), maxItems+1)...)
	if _, err := base.ApplyDelta(append(repeated, deltaEnd)); !errors.Is(err, errLimit) {
		t.Fatal(err)
	}
}
