/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"errors"
	"testing"
)

func TestRejectInvalidQueryRecords(t *testing.T) {
	mask := func(n, mode int32, extra ...property) object {
		return object{typeID: 171, fields: append([]property{{0, n}, {1, mode}}, extra...)}
	}
	part := func(m object, steps ...any) object {
		return object{typeID: 261, fields: []property{{0, m}, {1, steps}}}
	}
	plan := func(parts ...any) object {
		return object{typeID: 260, fields: []property{{0, int32(0)}, {1, parts}}}
	}
	full := mask(257, 3)
	encode := func(obj object) []byte {
		t.Helper()
		data, err := marshalFramed(obj)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	// A full mask ending on a word boundary must retain the high bit.
	good := encode(plan(part(mask(64, 3))))
	if r, err := DecodeQueryRecord(good); err != nil || r.Results[0].PartitionSet.Bits[0] != -1 {
		t.Fatalf("full mask: %v %v", r, err)
	}
	for _, data := range [][]byte{nil, {0x15, 0x64}, good[:len(good)-1], append(good, 0x40)} {
		if _, err := DecodeQueryRecord(data); err == nil {
			t.Fatalf("invalid framing accepted: %x", data)
		}
	}
	for _, m := range []object{
		mask(0, 3), mask(maxItems+1, 3), mask(10, 4), mask(10, 0, property{2, []int32{1}}),
		mask(10, 1), mask(10, 1, property{2, []int32{0, 0}}), mask(10, 1, property{2, []int32{-1}}),
		mask(10, 1, property{2, []int32{3, 7}}), mask(10, 1, property{2, []int64{1}}),
		mask(65, 2, property{3, []int64{0}}), mask(65, 2, property{3, []int64{0, 2}}),
		mask(65, 2, property{3, []int32{0, 1}}), mask(10, 1, property{2, []int32{0}}, property{3, []int64{1}}),
	} {
		if _, err := DecodeQueryRecord(encode(plan(part(m)))); err == nil {
			t.Fatalf("invalid mask: %+v", m)
		}
	}
	badStep := object{typeID: 262, fields: []property{{0, "test"}, {2, nil}, {5, []any{}}, {6, []any{}}}}
	badLookup := object{typeID: 263, fields: []property{{0, "balance"}, {2, int32(1)}}}
	for _, obj := range []object{
		plan(part(full), part(full)), plan(part(mask(10, 0)), part(full)),
		plan(object{typeID: 10001}), plan(part(full, object{typeID: 10001})),
		plan(part(full, badStep)), plan(part(full, object{typeID: 262, fields: []property{{0, "test"}, {5, []any{badLookup}}, {6, []any{}}}})),
		{typeID: 260, version: 1, fields: plan().fields},
		{typeID: 260, fields: []property{{1, []any{}}}},
		{typeID: 260, fields: []property{{0, int32(2)}, {1, []any{}}}},
		{typeID: 260, fields: []property{{0, int32(1)}, {1, ObjectArray{}}}},
		{typeID: 260, fields: []property{{0, int32(1)}, {1, []any{}}, {2, int32(0)}}},
	} {
		if _, err := DecodeQueryRecord(encode(obj)); err == nil {
			t.Fatalf("invalid plan: %+v", obj)
		}
	}
	// A tiny gap list must not expand into an unbounded number of mask words.
	var many []any
	for i := int32(0); i <= 64; i++ {
		many = append(many, part(mask(maxItems, 1, property{2, []int32{i}})))
	}
	if _, err := DecodeQueryRecord(encode(plan(many...))); !errors.Is(err, errLimit) {
		t.Fatalf("expansion: %v", err)
	}
}

// An unexpected type at the root or within a partial must never dispatch
// to a registered reader, even when the registry recognizes that type.
func TestQueryRecordRejectsApplicationTypes(t *testing.T) {
	var registry Registry
	if err := Register(&registry, 10000, 0, func(*Writer, QueryRecord) {}, func(*Reader) QueryRecord { return QueryRecord{} }); err == nil {
		t.Fatal("accepted a query result as an application registration")
	}
	type unexpected struct{}
	err := Register(&registry, 10001, 0, func(*Writer, unexpected) {}, func(*Reader) unexpected { t.Fatal("invoked application reader"); return unexpected{} })
	if err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[QueryRecord](NewCodec(&registry))
	other := object{typeID: 10001}
	for _, obj := range []object{other, {typeID: 260, fields: []property{{0, int32(1)}, {1, []any{other}}}}} {
		data, err := marshalFramed(obj)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.DeserializeResult(data); err == nil {
			t.Fatalf("accepted %x", data)
		}
	}
}
