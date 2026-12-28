/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"reflect"
	"testing"
)

func TestDecimalWidths(t *testing.T) {
	for _, tc := range []struct {
		width, digits int
		maxScale      int32
	}{{32, 7, 96}, {64, 16, 384}, {128, 34, 6144}} {
		limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(tc.digits)), nil)
		high := new(big.Int).Sub(limit, big.NewInt(1))
		for _, n := range []*big.Int{high, new(big.Int).Neg(high), big.NewInt(0)} {
			b, err := NewBigInteger(n)
			if err != nil {
				t.Fatal(err)
			}
			for _, scale := range []int32{1 - tc.maxScale, tc.maxScale} {
				d := BigDecimal{Unscaled: b, Scale: scale}
				frame, err := Encode(d)
				if err != nil {
					t.Fatal(d, err)
				}
				d.Bits = tc.width
				got, err := Decode(frame)
				if err != nil || got != d {
					t.Fatalf("got %v, want %v: %v", got, d, err)
				}
			}
		}
		overflow, err := NewBigInteger(limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range []BigDecimal{{Unscaled: overflow, Bits: tc.width}, {Scale: -tc.maxScale, Bits: tc.width}, {Scale: tc.maxScale + 1, Bits: tc.width}} {
			if _, err := Encode(d); err == nil {
				t.Errorf("accepted %+v", d)
			}
		}
		// Even when the smallest width suffices, preserve a wider tag and trailing zeros.
		d := BigDecimal{Unscaled: BigIntegerOf(-1230), Scale: 2, Bits: tc.width}
		frame, err := Encode(d)
		if err != nil {
			t.Fatal(err)
		}
		got, err := NewSerializer[BigDecimal](nil).DeserializeResult(frame.Bytes())
		if err != nil || got == nil || *got != d {
			t.Fatalf("decimal %v: %v %v", d, got, err)
		}
	}
}

func TestTaggedAndUniformValues(t *testing.T) {
	values := []any{
		Character(0), Character(0xffff), Character(0xfffd),
		YearMonthInterval{0, -11}, YearMonthInterval{-1, math.MinInt32},
		TimeInterval{-23, 59, 59, 999999999}, TimeInterval{0, -3, 60, 0},
		DayTimeInterval{-1, 1, 2, 3, 4}, DayTimeInterval{Nanoseconds: -1},
		ObjectArray{nil, Character('a'), BigDecimal{Bits: 128}},
		SparseArray{Length: 8, Entries: []Field{{1, nil}, {5, ObjectArray{nil, Character('A')}}}},
		UniformCollection{UniformInteger, []any{}},
		UniformArray{UniformString, []any{"", "a"}},
		SparseArray{ElementType: UniformBoolean, Length: 4, Entries: []Field{{1, false}, {3, true}}},
		UniformMap{UniformCharacter, UniformString, Map{{Character('a'), "A"}}},
		UniformMap{UniformBinary, 0, Map{{Binary{1}, nil}, {Binary{2}, ObjectArray{int32(1), int64(1)}}}},
	}
	for _, v := range values {
		data, err := NewSerializer[any](nil).Serialize(v)
		if err != nil {
			t.Fatalf("%#v: %v", v, err)
		}
		frame, err := NewRawValue(data)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(frame)
		if err != nil || !reflect.DeepEqual(got, v) {
			t.Fatalf("%#v: got %#v, %v", v, got, err)
		}
		for i := range data {
			if _, err := NewRawValue(data[:i]); err == nil {
				t.Errorf("accepted truncated %T at %d", v, i)
			}
		}
		if _, err := json.Marshal(v); !errors.Is(err, ErrUnsupported) {
			t.Errorf("JSON %T: %v", v, err)
		}
		keys := NewKeySerializer[any](nil)
		if _, err := keys.Serialize(v); err == nil {
			t.Errorf("accepted %T key", v)
		}
		if _, err := keys.Deserialize(data); err == nil {
			t.Errorf("decoded %T key", v)
		}
	}
}

func TestInvalidTaggedContainers(t *testing.T) {
	for _, bad := range []any{
		Character(-1), Character(0xd800), Character(0xdfff), Character('🥁'),
		BigDecimal{Bits: 16}, BigDecimal{Scale: 6145},
		YearMonthInterval{0, 12}, TimeInterval{Hours: math.MinInt32}, TimeInterval{Hours: 1, Minutes: -1},
		TimeInterval{Seconds: 60, Nanoseconds: 1}, DayTimeInterval{Days: -1, Hours: -1},
		SparseArray{Length: -1}, SparseArray{Length: 1, Entries: []Field{{1, nil}}},
		SparseArray{Length: 2, Entries: []Field{{1, nil}, {0, nil}}},
		SparseArray{Length: 3, Entries: []Field{{0, nil}, {0, nil}}},
		SparseArray{Length: 1, ElementType: UniformString, Entries: []Field{{0, nil}}},
		UniformCollection{}, UniformCollection{1, []any{}},
		UniformCollection{UniformBoolean, []any{int32(1)}}, UniformCollection{UniformString, []any{nil}},
		UniformArray{UniformInteger, nil}, UniformArray{UniformString, []any{Character('a')}},
		UniformMap{}, UniformMap{UniformString, UniformLong, Map{{"id", int32(1)}}},
		UniformMap{UniformString, UniformLong, Map{{"id", nil}}},
		UniformMap{UniformString, 0, Map{{nil, 1}}}, UniformMap{UniformString, 0, Map{{"id", 1}, {"id", 2}}},
		UniformMap{UniformInteger, 0, Map{{1, false}, {int32(1), true}}},
	} {
		if _, err := Encode(bad); err == nil {
			t.Errorf("accepted %#v", bad)
		}
	}
	for _, encoded := range []string{
		"15564040", "15564a0102", "15564e0140", "15560100", "155a4e01010040", "155a4e020000000040",
		"155c4e02016164016164", "155d4e41020000", "155d4e6400", "155843010000", "15564d01eda080", "154deda080",
	} {
		data := fromHex(t, encoded)
		if _, err := NewRawValue(data); err == nil {
			t.Errorf("raw accepted %s", encoded)
		}
		if _, err := NewSerializer[any](nil).Deserialize(data); err == nil {
			t.Errorf("typed accepted %s", encoded)
		}
	}
}

func TestContainerBudgets(t *testing.T) {
	for _, tc := range []struct {
		value any
		items int
	}{
		{SparseArray{Length: 8, Entries: []Field{{1, nil}, {5, ObjectArray{nil, Character('a')}}}}, 11},
		{SparseArray{Length: 8, ElementType: UniformString, Entries: []Field{{1, "one"}}}, 9},
		{UniformArray{UniformString, []any{"a", "b"}}, 3},
		{UniformMap{UniformString, UniformBoolean, Map{{"a", false}, {"b", true}}}, 5},
		{UniformMap{UniformString, 0, Map{{"a", ObjectArray{nil}}}}, 4},
	} {
		for _, allowed := range []int{tc.items, tc.items - 1} {
			w := writer{budget: budget{allowed}}
			err := w.value(tc.value, 0)
			if allowed == tc.items-1 {
				if !errors.Is(err, errLimit) {
					t.Fatalf("budget %d: %T got %v", allowed, tc.value, err)
				}
			} else if err != nil || w.remaining != 0 {
				t.Fatalf("budget %d: %T: %v", allowed, tc.value, err)
			}
		}
		data, err := marshalRaw(tc.value)
		if err != nil {
			t.Fatal(err)
		}
		for _, validate := range []bool{true, false} {
			r := reader{data: data, budget: budget{tc.items - 1}, validateOnly: validate}
			if _, err := r.value(0); err != nil || r.remaining != 0 {
				t.Fatalf("read %T: %v", tc.value, err)
			}
			r.data, r.remaining = data, tc.items-2
			if _, err := r.value(0); !errors.Is(err, errLimit) {
				t.Fatalf("read %T exceeded budget: %v", tc.value, err)
			}
		}
	}
	data := append(bytes.Repeat([]byte{0x57, 1}, maxDepth-1), 0x56, 0x41, 1, 0)
	if _, err := readRoot(data, nil, true); !errors.Is(err, errLimit) {
		t.Fatal("uniform depth", err)
	}
}

func TestRegisteredFieldsAndOperationResults(t *testing.T) {
	type order struct {
		Amount BigDecimal
		Items  ObjectArray
	}
	var registry Registry
	err := Register(&registry, 10008, 0, func(w *Writer, v order) {
		w.WriteObject(0, v.Amount)
		w.WriteObject(1, v.Items)
	}, func(r *Reader) order {
		return order{Read[BigDecimal](r, 0), Read[ObjectArray](r, 1)}
	})
	if err != nil {
		t.Fatal(err)
	}
	amount := BigDecimal{Unscaled: BigIntegerOf(120), Scale: 2, Bits: 128}
	o := order{amount, ObjectArray{Character('A'), amount}}
	codec := NewCodec(&registry)
	s := NewSerializer[any](codec)
	for _, v := range []any{
		ObjectArray{o, amount},
		SparseArray{Length: 2, Entries: []Field{{0, o}}},
		UniformMap{KeyType: UniformString, Entries: Map{{"order", o}, {"empty", nil}}},
	} {
		data, err := s.Serialize(v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.Deserialize(data)
		if err != nil || got == nil || !reflect.DeepEqual(*got, v) {
			t.Fatalf("%T: %v, %v", v, got, err)
		}
		if _, err := NewRawValue(data); err != nil {
			t.Fatal(err)
		}
		if _, err := NewSerializer[any](nil).Deserialize(data); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("unregistered %T: %v", v, err)
		}
		result, err := codec.DecodeAggregation(data)
		if err != nil {
			t.Fatal(err)
		}
		want := v
		if _, ok := v.(ObjectArray); ok {
			want = ResultArray{o, Decimal{Unscaled: *big.NewInt(120), Scale: 2}}
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("operation got %#v, want %#v", result, want)
		}
	}
}
