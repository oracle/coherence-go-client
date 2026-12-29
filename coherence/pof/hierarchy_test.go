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
	"strings"
	"testing"
)

type PortableBase struct {
	PortableState
	Name *string
}
type portableLeaf struct {
	PortableBase
	Balance int64
}
type portableEnvelope struct {
	PortableState
	Count int32
	Item  *portableLeaf
}

func portableRegistry(t *testing.T) *Registry {
	t.Helper()
	r := &Registry{}
	if err := RegisterPortable[PortableBase](r, 10003, 2, PortableField{Index: 0, Name: "Name"}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterPortable[portableLeaf](r, 10001, 1, PortableField{Index: 0, Name: "Balance"}); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPortableRegistration(t *testing.T) {
	r := &Registry{}
	field := PortableField{Index: 0, Name: "Name"}
	balance := PortableField{Index: 0, Name: "Balance"}
	type shadow struct {
		PortableBase
		Name string
	}
	for _, err := range []error{
		RegisterPortable[portableLeaf](r, 10001, 1, balance),
		RegisterPortable[PortableBase](r, 999, 0, field),
		RegisterPortable[PortableBase](r, math.MaxInt32, 0, field),
		RegisterPortable[PortableBase](r, 10003, -1, field),
		RegisterPortable[PortableBase](r, 10003, 1),
		RegisterPortable[PortableBase](r, 10003, 1, PortableField{Index: -1, Name: "Name"}),
		RegisterPortable[PortableBase](r, 10003, 1, PortableField{Index: math.MaxInt32, Name: "Name"}),
		RegisterPortable[int](r, 10003, 1),
		RegisterPortable[portableEnvelope](r, 10004, 1, PortableField{Index: 0, Name: "Count"}, PortableField{Index: 1, Name: "Item", Boxed: true}),
	} {
		if err == nil {
			t.Fatal("invalid schema accepted")
		}
	}
	if err := RegisterPortable[PortableBase](r, 10003, 2, field); err != nil {
		t.Fatal(err)
	}
	snapshot := NewCodec(r)
	for _, err := range []error{
		RegisterPortable[shadow](r, 10002, 1, field),
		RegisterPortable[PortableBase](r, 10002, 1, field),
		RegisterPortable[portableLeaf](r, 10003, 1, balance),
		RegisterPortable[portableLeaf](r, 10001, 1, field),
		Register[PortableBase](r, 10002, 1, func(*Writer, PortableBase) {}, func(*Reader) PortableBase { return PortableBase{} }),
	} {
		if err == nil {
			t.Fatal("accepted duplicate, shadow or inherited declaration")
		}
	}
	fields := []PortableField{balance}
	if err := RegisterPortable[portableLeaf](r, 10001, 1, fields...); err != nil {
		t.Fatal(err)
	}
	fields[0].Name = "Other"
	if err := RegisterPortable[portableEnvelope](r, 10004, 1, PortableField{Index: 0, Name: "Count"}, PortableField{Index: 1, Name: "Item", Boxed: true}); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[portableEnvelope](NewCodec(r))
	frame, err := s.Serialize(portableEnvelope{Count: 1, Item: &portableLeaf{Balance: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewSerializer[any](snapshot).Deserialize(frame); err == nil {
		t.Fatal("changed snapshot")
	}
	value, err := s.Deserialize(frame)
	if err != nil || value.Count != 1 || value.Item.Balance != 1 {
		t.Fatalf("nested: %+v %v", value, err)
	}
	if _, err = NewSerializer[portableLeaf](NewCodec(portableRegistry(t))).Serialize(*value.Item); err == nil {
		t.Fatal("mixed schema state")
	}
}

func TestPortableOpaqueLevels(t *testing.T) {
	r := portableRegistry(t)
	type unknown struct{}
	if err := Register(r, 12000, 0, func(*Writer, unknown) {}, func(*Reader) unknown { t.Fatal("opaque value was materialized"); return unknown{} }); err != nil {
		t.Fatal(err)
	}
	codec := NewCodec(r)
	s := NewSerializer[portableLeaf](codec)
	frame := func(name string, balance int64) []byte {
		opaque := UserType{12000, 7, []Field{{3, int64(0)}, {5, nil}}}
		raw, err := Encode(UserType{10001, 0, []Field{
			{10001, UserType{10001, 9, []Field{{0, balance}, {3, opaque}}}},
			{10002, UserType{10002, 6, []Field{{1, []any{opaque}}}}},
			{10003, UserType{10003, 4, []Field{{0, name}, {1, opaque}}}},
			{13000, UserType{13000, 0, nil}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return raw.Bytes()
	}
	in := frame("Ada", 42)
	back, err := s.Deserialize(in)
	if err != nil {
		t.Fatal(err)
	}
	clear(in)
	name := "Lin"
	back.Name, back.Balance = &name, 0
	got, err := s.Serialize(*back)
	if err != nil || !bytes.Equal(got, frame("Lin", 0)) || back.DataVersionFor(10002) != 6 {
		t.Fatalf("opaque edit %x: %v", got, err)
	}
	list := NewSerializer[[]any](codec)
	all, err := list.Serialize([]any{*back})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = list.Deserialize(all); err != nil {
		t.Fatal(err)
	}
	type other struct{}
	if err = Register(r, 10002, 0, func(*Writer, other) {}, func(*Reader) other { return other{} }); err != nil {
		t.Fatal(err)
	}
	later := NewSerializer[portableLeaf](NewCodec(r))
	if _, err = later.Deserialize(got); err == nil {
		t.Fatal("read unrelated registered class")
	}
	if _, err = later.Serialize(*back); err == nil {
		t.Fatal("wrote unrelated registered class")
	}
}

func TestPortableMalformed(t *testing.T) {
	s := NewSerializer[portableLeaf](NewCodec(portableRegistry(t)))
	for _, bad := range []UserType{
		{10001, 1, nil}, {10001, 0, nil}, {10001, 0, []Field{{0, "flat"}}}, {10001, 0, []Field{{10001, nil}}},
		{10001, 0, []Field{{10001, UserType{10003, 0, nil}}}},
		{10001, 0, []Field{{10001, UserType{10001, 0, []Field{{0, int32(1)}}}}}},
		{10001, 0, []Field{{10003, UserType{10003, 1, nil}}}},
	} {
		raw, err := Encode(bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Deserialize(raw.Bytes()); err == nil {
			t.Fatalf("accepted %#v", bad)
		}
	}
	raw, err := Encode(UserType{10001, 0, []Field{{10001, UserType{10001, 0, nil}}, {10002, UserType{10002, 0, []Field{{1, "London"}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	data := raw.Bytes()
	for n := 1; n < len(data); n++ {
		if _, err = s.Deserialize(data[:n]); err == nil {
			t.Fatalf("accepted truncation at %d", n)
		}
	}
	for _, v := range [][]byte{{0x5e, 1}, {0x5f, 0}, {0x42, 0x80, 0}, {0x64, 0, 0x64}} {
		if _, err = s.Deserialize(bytes.Replace(data, []byte("\x4e\x06London"), v, 1)); err == nil {
			t.Fatalf("accepted %x", v)
		}
	}
}

func TestPortableCombinedLimits(t *testing.T) {
	s := NewSerializer[PortableBase](NewCodec(portableRegistry(t)))
	// The missing known property is added by the writer. The opaque
	// collection consumes all remaining slots in the incoming record.
	bounded := func(v any) *PortableBase {
		t.Helper()
		raw, err := Encode(UserType{10003, 0, []Field{{10003, UserType{10003, 4, []Field{{1, v}}}}}})
		if err != nil {
			t.Fatal(err)
		}
		value, err := s.Deserialize(raw.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	if _, err := s.Serialize(*bounded(make([]any, maxItems-3))); !errors.Is(err, errLimit) {
		t.Fatalf("items: %v", err)
	}
	v := bounded("future")
	large := strings.Repeat("x", maxBytes-18)
	v.Name = &large
	if _, err := s.Serialize(*v); !errors.Is(err, errLimit) {
		t.Fatalf("bytes: %v", err)
	}
	var deep any
	for range maxDepth - 3 {
		deep = []any{deep}
	}
	v = bounded(deep)
	if _, err := s.Serialize(*v); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSerializer[[]any](s.codec).Serialize([]any{*v}); !errors.Is(err, errLimit) {
		t.Fatalf("depth: %v", err)
	}
}
