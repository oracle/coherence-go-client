/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"strconv"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

func TestPackedNumbers(t *testing.T) {
	for _, x := range []int64{math.MinInt64, math.MinInt32, -8193, -8192, -65, -64, -1, 0, 1, 63, 64, 8191, 8192, math.MaxInt32, math.MaxInt64} {
		data := appendPacked(nil, x)
		r := reader{data: data}
		if got, err := r.packed(64); err != nil || got != x || len(r.data) != 0 {
			t.Fatalf("packed %d as %x, read %d, %v", x, data, got, err)
		}
		for i := range data {
			partial := reader{data: data[:i]}
			if _, err := partial.packed(64); !errors.Is(err, errTruncated) {
				t.Fatalf("truncation of %x at %d: %v", data, i, err)
			}
		}
	}
	b, err := marshalRaw(int(1))
	if err != nil || !bytes.Equal(b, []byte{0x41, 1}) {
		t.Fatalf("int(1) encoded as %x, %v", b, err)
	}
	if strconv.IntSize == 64 {
		large := int64(math.MaxInt32) + 1
		if _, err = marshalRaw(int(large)); !errors.Is(err, errInvalid) {
			t.Fatalf("accepted int overflow: %v", err)
		}
	}
}

func TestCompactValues(t *testing.T) {
	for _, tc := range []struct {
		b    byte
		want any
	}{
		{0x60, false}, {0x61, true}, {0x62, ""}, {0x63, []any{}}, {0x64, nil},
		{0x68, compactInt(-1)}, {0x69, compactInt(0)}, {0x7f, compactInt(22)},
	} {
		got, err := unmarshalRaw([]byte{tc.b})
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("compact %x: got %#v, %v", tc.b, got, err)
		}
	}
}

func TestRejectedRoots(t *testing.T) {
	for _, tc := range []struct {
		hex  string
		want error
	}{
		{"", errTruncated}, {"6464", errInvalid}, {"4a02", errInvalid},
		{"418000", errInvalid}, {"418080808010", errInvalid}, {"4280808080808080808002", errInvalid},
		{"40808004", errInvalid}, {"4e40", errInvalid}, {"4e01ff", errInvalid},
		{"4ebfffffff0f", errLimit}, {"5501", errTruncated}, {"5540", errInvalid},
		{"55bfffffff0f", errLimit}, {"5b0164", errTruncated}, {"58410200", errTruncated},
		{"1540", errInvalid}, {"15000064006440", errInvalid}, {"15000064", errTruncated},
		{"5e", ErrUnsupported}, {"5f00", ErrUnsupported}, {"585f00", ErrUnsupported}, {"c001", ErrUnsupported},
	} {
		if _, err := unmarshalRaw(fromHex(t, tc.hex)); !errors.Is(err, tc.want) {
			t.Errorf("input %q got %v, want %v", tc.hex, err, tc.want)
		}
	}
	var unsupported *UnsupportedTypeError
	if _, err := unmarshalRaw([]byte{0x5f}); !errors.As(err, &unsupported) || unsupported.ID != -32 {
		t.Fatalf("missing reference type: %v", err)
	}
	for _, v := range []any{object{typeID: -1}, object{version: -1}, object{fields: []property{{1, nil}, {0, nil}}}, string([]byte{0xff})} {
		if _, err := marshalFramed(v); !errors.Is(err, errInvalid) {
			t.Errorf("encoded invalid value %v: %v", v, err)
		}
	}
	if _, err := marshalRaw(uint64(1)); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unsigned input: %v", err)
	}
}

func TestBounds(t *testing.T) {
	data := make([]byte, maxBytes+1)
	if _, err := unmarshalRaw(data); !errors.Is(err, errLimit) {
		t.Fatal("input byte limit", err)
	}
	if _, err := marshalRaw(data); !errors.Is(err, errLimit) {
		t.Fatal("output byte limit", err)
	}

	var nested any
	for range maxDepth - 1 {
		nested = []any{nested}
	}
	limit, err := marshalRaw(nested)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = unmarshalRaw(limit); err != nil {
		t.Fatal(err)
	}
	if _, err = unmarshalRaw(append([]byte{0x55, 1}, limit...)); !errors.Is(err, errLimit) {
		t.Fatal("reader recursion limit", err)
	}
	cyclic := make([]any, 1)
	cyclic[0] = cyclic
	if _, err = marshalRaw(cyclic); !errors.Is(err, errLimit) {
		t.Fatal("writer recursion limit", err)
	}

	// Outer and inner counts fit independently, but not in aggregate.
	half := maxItems / 2
	b := appendPacked([]byte{0x55}, int64(half))
	b = appendPacked(append(b, 0x55), int64(half))
	b = append(b, bytes.Repeat([]byte{0x64}, maxItems)...)
	if _, err = unmarshalRaw(b); !errors.Is(err, errLimit) {
		t.Fatal("reader element limit", err)
	}
	if _, err = marshalRaw([]any{make([]int32, half), make([]int32, half)}); !errors.Is(err, errLimit) {
		t.Fatal("writer element limit", err)
	}
}

func TestTruncatedVectors(t *testing.T) {
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range pack.Vectors {
		data := fromHex(t, v.FramedHex)
		for i := range data {
			if _, err = unmarshalFramed(data[:i]); err == nil {
				t.Fatalf("accepted %s truncated at %d", v.ID, i)
			}
		}
	}
}

func FuzzPOF(f *testing.F) {
	pack, err := pofvectors.Load()
	if err != nil {
		f.Fatal(err)
	}
	for _, v := range pack.Vectors {
		b, err := hex.DecodeString(v.FramedHex)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	for _, v := range pack.Invalid {
		b, err := hex.DecodeString(v.FramedHex)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		v, err := unmarshalFramed(data)
		if err != nil {
			return
		}
		b, err := marshalFramed(v)
		// Expanding compact values may cross the byte budget.
		if errors.Is(err, errLimit) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		again, err := unmarshalFramed(b)
		if err != nil {
			t.Fatal(err)
		}
		// Compare encodings rather than floating point equality for NaNs.
		stable, err := marshalFramed(again)
		if err != nil || !bytes.Equal(b, stable) {
			t.Fatal("unstable encoding", err)
		}
	})
}
