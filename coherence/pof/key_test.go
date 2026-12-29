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
	"reflect"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

func TestCanonicalKeys(t *testing.T) {
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	if err := Register(&registry, 10001, 0, writeKey, readKey); err != nil {
		t.Fatal(err)
	}
	keys := NewKeySerializer[any](NewCodec(&registry))
	for _, v := range pack.Vectors {
		var key any
		switch v.Type {
		case "Integer", "Long", "Short", "Boolean", "String", "Float", "Double":
			key = fixtureValue(t, v)
		case "CompositeKey":
			key = customerKey{Tenant: "west", ID: 9007199254740993}
		default:
			continue
		}
		want := fromHex(t, v.FramedHex)
		data, err := keys.Serialize(key)
		if err != nil || !bytes.Equal(data, want) {
			t.Fatalf("%s encoded %x, want %x: %v", v.ID, data, want, err)
		}
		got, err := keys.Deserialize(want)
		if err != nil || got == nil || *got != key {
			t.Fatalf("%s key mismatch: %v, %v", v.ID, got, err)
		}
	}
	// A typed int handle has a single natural mapping back from Integer.
	ints := NewKeySerializer[int](nil)
	if got, err := ints.Deserialize([]byte{0x15, 0x41, 1}); err != nil || got == nil || *got != 1 {
		t.Fatalf("int: %v %v", got, err)
	}
}

func TestUnsafeKeys(t *testing.T) {
	type unstable struct{ P *int }
	type omitted struct{ A, B int32 }
	type evolving struct{ State Evolution }
	var registry Registry
	if err := Register(&registry, 10010, 0, func(w *Writer, k unstable) { w.Write(0, 0) }, func(*Reader) unstable { return unstable{} }); err != nil {
		t.Fatal(err)
	}
	if err := Register(&registry, 10011, 0, func(w *Writer, k omitted) { w.Write(0, k.A) }, func(r *Reader) omitted { return omitted{A: Read[int32](r, 0)} }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterEvolvable(&registry, 10012, 0, 0, func(*Writer, evolving) {}, func(*Reader) evolving { return evolving{} }, func(e *evolving) *Evolution { return &e.State }); err != nil {
		t.Fatal(err)
	}
	codec := NewCodec(&registry)
	keys := NewKeySerializer[any](codec)
	raw, err := NewRawValue([]byte{0x15, 0x41, 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []any{nil, 1, []byte{1}, []any{true}, raw, new(int), math.NaN(), math.Copysign(0, -1), float32(math.NaN()), unstable{}, omitted{1, 2}, evolving{}} {
		if _, err := keys.Serialize(key); !errors.Is(err, ErrUnsupported) {
			t.Errorf("accepted unstable %T: %v", key, err)
		}
	}
	// A deliberately omitted field in incoming bytes must not collapse
	// into the same local key as its default value.
	foreign, err := marshalFramed(fixtureObject(10011, 0, int32(1), int32(2)))
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range [][]byte{
		nil, {0x15, 0x64}, {0x15, 0x6a}, {0x15, 0x61}, {0x15, 0x62},
		{0x15, 0x45, 0x7f, 0xf8, 0, 0, 0, 0, 0, 1}, // Double NaN with a payload
		{0x15, 0x58, 0x4b, 0}, {0x0d, 1, 0x15, 0x41, 1}, foreign,
	} {
		if _, err := keys.Deserialize(frame); err == nil {
			t.Errorf("accepted key %x", frame)
		}
	}
}

func TestComparableKeyForms(t *testing.T) {
	keys := NewKeySerializer[any](nil)
	values := NewSerializer[any](nil)
	seen := make(map[any]bool)
	for _, tc := range []struct{ key, value any }{
		{BinaryKey("\x00\xff"), Binary{0, 255}},
		{BinaryKey(""), Binary{}}, {"", ""},
		{float32(0), float32(0)}, {float64(0), float64(0)},
		{Float32NegativeZero, math.Float32frombits(1 << 31)},
		{Float64NegativeZero, math.Float64frombits(1 << 63)},
		{Float32NaN, math.Float32frombits(0x7fc00000)},
		{Float64NaN, math.Float64frombits(0x7ff8000000000000)},
	} {
		frame, err := values.Serialize(tc.value)
		if err != nil {
			t.Fatal(err)
		}
		key, err := keys.Deserialize(frame)
		if err != nil || key == nil || *key != tc.key || seen[*key] {
			t.Fatalf("%x: expected distinct %T(%v), got %v, %v", frame, tc.key, tc.key, key, err)
		}
		seen[*key] = true
		if got, err := keys.Serialize(*key); err != nil || !bytes.Equal(got, frame) {
			t.Fatalf("%T: got %x, %v; want %x", tc.key, got, err, frame)
		}
		v, err := values.Deserialize(frame)
		if err != nil || v == nil || reflect.TypeOf(*v) != reflect.TypeOf(tc.value) {
			t.Fatalf("value %x lost ordinary type %T: %v", frame, tc.value, err)
		}
	}
	for _, k := range []any{Binary{1}, FloatKey(0), FloatKey(99)} {
		if _, err := keys.Serialize(k); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("accepted %v: %v", k, err)
		}
	}
}
