/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

func TestUniformDecimalWidths(t *testing.T) {
	for bits, typ := range map[int]UniformType{32: UniformDecimal32, 64: UniformDecimal64, 128: UniformDecimal128} {
		d := BigDecimal{Unscaled: BigIntegerOf(-350), Scale: 2}
		got := editFrame(t, UniformArray{typ, []any{d}})
		value, err := Decode(got)
		d.Bits = bits
		if err != nil || !reflect.DeepEqual(value, UniformArray{typ, []any{d}}) {
			t.Fatalf("decimal%d %v: %v", bits, value, err)
		}
		explicit := editFrame(t, d)
		item, ok, err := got.Property(0)
		if err != nil || !ok || !bytes.Equal(item.Bytes(), explicit.Bytes()) {
			t.Fatalf("standalone value: %v", err)
		}
		d.Bits = 32
		if bits == 32 {
			d.Bits = 128
		}
		if _, err := Encode(UniformCollection{typ, []any{d}}); err == nil {
			t.Fatal("accepted mismatched width")
		}
	}
	tooBig := BigDecimal{Unscaled: BigIntegerOf(10000000)}
	if _, err := Encode(UniformCollection{UniformDecimal32, []any{tooBig}}); err == nil {
		t.Fatal("rounded decimal32")
	}
}

func TestUniformRecordDeclarations(t *testing.T) {
	const typ = UniformType(10012)
	empty := UniformCollection{ElementType: typ}
	b := editFrame(t, empty)
	s := NewSerializer[any](NewCodec(nil))
	if _, err := s.Serialize(empty); err == nil {
		t.Fatal("unregistered empty declaration")
	}
	if _, err := s.Deserialize(b.Bytes()); err == nil {
		t.Fatal("accepted unknown type")
	}
	record := UserType{TypeID: int32(typ), Version: 1, Fields: []Field{{0, "B"}}}
	for _, invalid := range []any{
		UniformCollection{typ, []any{nil}}, UniformArray{typ, []any{UserType{TypeID: 10013}}},
		UniformMap{typ, UniformInteger, Map{{record, 1}, {record, 2}}},
		SparseArray{Length: 4, Entries: []Field{{3, "x"}}, ElementType: typ},
	} {
		if _, err := Encode(invalid); err == nil {
			t.Fatalf("accepted %#v", invalid)
		}
	}
	if _, err := s.Serialize(UniformArray{typ, []any{record}}); err == nil {
		t.Fatal("unregistered item encoded")
	}
	type registered struct{ Value string }
	var registry Registry
	if err := Register(&registry, int32(typ), 0, func(w *Writer, v registered) { w.Write(0, v.Value) }, func(r *Reader) registered { return registered{Read[string](r, 0)} }); err != nil {
		t.Fatal(err)
	}
	bound := NewSerializer[any](NewCodec(&registry))
	if _, err := bound.Serialize(UniformCollection{typ, []any{record}}); err == nil {
		t.Fatal("accepted unbound record in bound slot")
	}
	newer := editFrame(t, UniformCollection{typ, []any{record}})
	if _, err := bound.Deserialize(newer.Bytes()); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("accepted newer version: %v", err)
	}
	if _, err := bound.Serialize(UniformArray{typ, []any{registered{"A"}, nil}}); err == nil {
		t.Fatal("accepted null")
	}
}

func TestMapValueEdits(t *testing.T) {
	tagged := editFrame(t, Map{{int32(1), "first"}, {int64(1), nil}})
	k := editFrame(t, int64(1))
	old, ok, err := tagged.MapValue(k)
	if err != nil || !ok || !bytes.Equal(old.Bytes(), editFrame(t, nil).Bytes()) {
		t.Fatalf("mapped null: %v %v", ok, err)
	}
	changed, err := tagged.WithMapValue(k, editFrame(t, false))
	want := editFrame(t, Map{{int32(1), "first"}, {int64(1), false}})
	if err != nil || !bytes.Equal(changed.Bytes(), want.Bytes()) {
		t.Fatalf("changed sibling: %x: %v", changed.Bytes(), err)
	}
	absent := editFrame(t, "missing")
	if _, ok, err := tagged.MapValue(absent); ok || err != nil {
		t.Fatal("missing key matched")
	}
	if _, err := tagged.WithMapValue(absent, k); err == nil {
		t.Fatal("inserted key")
	}
	if _, _, err := k.MapValue(k); err == nil {
		t.Fatal("selected non-map")
	}
	duplicate, err := NewRawValue(fromHex(t, "155b02410164410164"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := duplicate.MapValue(editFrame(t, int32(1))); err == nil {
		t.Fatal("accepted ambiguous key")
	}
}

func TestUniformMapValueEdits(t *testing.T) {
	const id = 10012
	record := UserType{TypeID: id, Fields: []Field{{0, "B"}}}
	key := editFrame(t, record)
	one := BigDecimal{Unscaled: BigIntegerOf(125), Scale: 2, Bits: 128}
	two := BigDecimal{Unscaled: BigIntegerOf(250), Scale: 2, Bits: 128}
	m := func(v BigDecimal) RawValue { return editFrame(t, UniformMap{id, UniformDecimal128, Map{{record, v}}}) }
	raw := m(one)
	if v, ok, err := raw.MapValue(key); err != nil || !ok || !bytes.Equal(v.Bytes(), editFrame(t, one).Bytes()) {
		t.Fatalf("invalid declared value %v %v", ok, err)
	}
	if v, err := raw.WithMapValue(key, editFrame(t, two)); err != nil || !bytes.Equal(v.Bytes(), m(two).Bytes()) {
		t.Fatalf("wrong map bytes: %v", err)
	}
	two.Bits = 32
	if _, err := raw.WithMapValue(key, editFrame(t, two)); err == nil {
		t.Fatal("changed declared width")
	}
	if _, ok, err := raw.MapValue(editFrame(t, "B")); err != nil || ok {
		t.Fatal("wrong key type")
	}
}
