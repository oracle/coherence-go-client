/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func editFrame(t *testing.T, x any) RawValue {
	t.Helper()
	v, err := Encode(x)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestPropertyEdits(t *testing.T) {
	record := func(fields ...Field) RawValue {
		return editFrame(t, UserType{10001, 3, []Field{{1, UserType{10003, 4, fields}}, {7, int64(43)}}})
	}
	first, last := Field{0, Compact{int32(1)}}, Field{math.MaxInt32 - 1, false}
	original := record(first, last)
	value := editFrame(t, int64(1))
	check := func(v RawValue, expected RawValue, err error) {
		t.Helper()
		if err != nil || !bytes.Equal(v.Bytes(), expected.Bytes()) {
			t.Fatalf("got %x want %x (%v)", v.frame, expected.frame, err)
		}
	}
	added, err := original.WithProperty(&value, 1, 1000)
	check(added, record(first, Field{1000, int64(1)}, last), err)
	clear(value.frame)
	got, found, err := added.Property(1, 1000)
	if !found {
		t.Fatal("insert missing")
	}
	check(got, editFrame(t, int64(1)), err)
	clear(got.frame)
	null := editFrame(t, nil)
	changed, err := added.WithProperty(&null, 1, 1000)
	check(changed, record(first, Field{1000, nil}, last), err)
	got, found, err = changed.Property(1, 1000)
	if !found {
		t.Fatal("explicit null absent")
	}
	check(got, null, err)
	removed, err := changed.WithProperty(nil, 1, 1000)
	check(removed, original, err)
	again, err := removed.WithProperty(nil, 1, 1000)
	check(again, original, err)
	if _, ok, err := original.Property(1, 1000); ok || err != nil {
		t.Fatal("source changed", err)
	}
	if _, err := original.WithProperty(&RawValue{}, 1); err == nil {
		t.Fatal("zero replacement accepted")
	}
	for _, path := range [][]int32{nil, {-1}, {math.MaxInt32}, {3, 0}, {7, 0}, make([]int32, maxDepth)} {
		if _, _, err := original.Property(path...); err == nil {
			t.Errorf("read invalid path %v", path)
		}
		if _, err := original.WithProperty(&null, path...); err == nil {
			t.Errorf("edited invalid path %v", path)
		}
	}
}

func TestPropertyEditLimits(t *testing.T) {
	outer, err := Encode(UserType{1000, 1, []Field{{0, false}, {2, nil}}})
	if err != nil {
		t.Fatal(err)
	}
	var nested any = int32(1)
	for i := 1; i < maxDepth; i++ {
		nested = []any{nested}
	}
	for _, x := range []any{nested, make([]any, maxItems-1)} {
		v, err := Encode(x)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = outer.WithProperty(&v, 1); !errors.Is(err, errLimit) {
			t.Fatalf("combined budget: %v", err)
		}
	}
}

func TestSequenceProperties(t *testing.T) {
	// Read a typed element back out of an untagged sequence, then
	// replace it without adding a tag or changing sibling bytes.
	nan := math.Float64frombits(0x7ff8000000000001)
	for _, tc := range []struct {
		before, old, next, after any
	}{
		{[]bool{true, false}, false, true, []bool{true, true}},
		{[]byte{0, 255}, Octet(255), Octet(64), []byte{0, 64}},
		{[]int16{0, 1}, int16(1), int16(-1000), []int16{0, -1000}},
		{[]int32{0, 1}, int32(1), int32(1000), []int32{0, 1000}},
		{[]int64{1, 2}, int64(2), int64(math.MinInt64), []int64{1, math.MinInt64}},
		{[]float32{0, 1}, float32(1), float32(2.5), []float32{0, 2.5}},
		{[]float64{nan, 0}, float64(0), math.Copysign(0, -1), []float64{nan, math.Copysign(0, -1)}},
		{[]uint16{0xd800, 'a'}, Character('a'), Character('€'), []uint16{0xd800, '€'}},
		{UniformArray{UniformString, []any{"", "old"}}, "old", "π", UniformArray{UniformString, []any{"", "π"}}},
		{UniformCollection{UniformBinary, []any{Binary{1}, Binary{}}}, Binary{}, Binary{2, 3}, UniformCollection{UniformBinary, []any{Binary{1}, Binary{2, 3}}}},
		{UniformCollection{UniformBigInteger, []any{BigIntegerOf(0), BigIntegerOf(1)}}, BigIntegerOf(1), BigIntegerOf(-123), UniformCollection{UniformBigInteger, []any{BigIntegerOf(0), BigIntegerOf(-123)}}},
	} {
		src, dst := editFrame(t, tc.before), editFrame(t, tc.after)
		got, ok, err := src.Property(1)
		if err != nil || !ok || !bytes.Equal(got.frame, editFrame(t, tc.old).frame) {
			t.Fatalf("%T property: %x, %v", tc.before, got.frame, err)
		}
		clear(got.frame)
		next := editFrame(t, tc.next)
		modified, err := src.WithProperty(&next, 1)
		clear(next.frame)
		if err != nil || !bytes.Equal(modified.frame, dst.frame) || !bytes.Equal(src.frame, editFrame(t, tc.before).frame) {
			t.Fatalf("%T edit: %x, want %x (%v)", tc.before, modified.frame, dst.frame, err)
		}
	}
}

func TestSparsePropertyEdits(t *testing.T) {
	original := func(fields ...Field) RawValue {
		return editFrame(t, []any{SparseArray{Length: 200, Entries: fields}})
	}
	first, last := Field{1, Compact{int32(2)}}, Field{170, UserType{10200, 3, []Field{{2, true}}}}
	src := original(first, last)
	if _, ok, err := src.Property(0, 123); ok || err != nil {
		t.Fatal("sparse hole", err)
	}
	null := editFrame(t, nil)
	inserted, err := src.WithProperty(&null, 0, 123)
	if err != nil || !bytes.Equal(inserted.frame, original(first, Field{123, nil}, last).frame) {
		t.Fatal("sparse insert", err)
	}
	if got, ok, err := inserted.Property(0, 123); err != nil || !ok || !bytes.Equal(got.frame, null.frame) {
		t.Fatal("sparse null", err)
	}
	removed, err := inserted.WithProperty(nil, 0, 123)
	if err != nil || !bytes.Equal(removed.frame, src.frame) {
		t.Fatal("sparse delete", err)
	}
	changed, err := src.WithProperty(nil, 0, 170, 2)
	if err != nil || !bytes.Equal(changed.frame, original(first, Field{170, UserType{10200, 3, nil}}).frame) {
		t.Fatal("nested delete", err)
	}
}

func TestInvalidSequenceEdits(t *testing.T) {
	src := editFrame(t, ObjectArray{
		[]int64{1}, SparseArray{Length: 1, ElementType: UniformLong}, Map{{"key", true}}, Binary{2}, []uint16{0xdc00}, []any{}, nil,
	})
	null := editFrame(t, nil)
	for _, path := range [][]int32{{-1}, {7}, {0, -1}, {0, 1}, {0, 0, 0}, {1, 1}, {1, 0, 0}, {2, 0}, {3, 0}, {4, 0}, {5, 0}, {6, 0}} {
		if _, _, err := src.Property(path...); err == nil {
			t.Errorf("read invalid position %v", path)
		}
		if _, err := src.WithProperty(&null, path...); err == nil {
			t.Errorf("edited invalid position %v", path)
		}
	}
	for _, x := range []any{nil, Compact{int32(1)}, int32(1), "1"} {
		v := editFrame(t, x)
		for _, index := range []int32{0, 1} {
			if _, err := src.WithProperty(&v, index, 0); err == nil {
				t.Errorf("accepted %T in uniform Long position %d", x, index)
			}
		}
	}
	if _, err := src.WithProperty(nil, 0); !errors.Is(err, ErrUnsupported) {
		t.Fatal("dense delete", err)
	}
	graph, err := EncodeGraph(&UserType{TypeID: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = src.WithProperty(&graph, 0); err == nil {
		t.Fatal("spliced a reference graph")
	}
}

func TestSequencePropertyLimits(t *testing.T) {
	// byte[] can legitimately have more bytes than the item budget.
	src := editFrame(t, []any{make([]byte, maxItems+1), nil})
	last := editFrame(t, Octet(255))
	edited, err := src.WithProperty(&last, 0, maxItems)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := edited.Property(0, maxItems); err != nil || !ok || !bytes.Equal(got.frame, last.frame) {
		t.Fatal("byte array", err)
	}
	for _, x := range []any{make([]byte, maxBytes-maxItems), SparseArray{Length: maxItems - 1}} {
		v := editFrame(t, x)
		if _, err := src.WithProperty(&v, 1); !errors.Is(err, errLimit) {
			t.Fatalf("%T combined budget: %v", x, err)
		}
	}
}
