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

func TestPropertyEdits(t *testing.T) {
	encode := func(x any) RawValue {
		t.Helper()
		v, err := Encode(x)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	record := func(fields ...Field) RawValue {
		return encode(UserType{10001, 3, []Field{{1, UserType{10003, 4, fields}}, {7, int64(43)}}})
	}
	first, last := Field{0, Compact{int32(1)}}, Field{math.MaxInt32 - 1, false}
	original := record(first, last)
	value := encode(int64(1))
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
	check(got, encode(int64(1)), err)
	clear(got.frame)
	null := encode(nil)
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
