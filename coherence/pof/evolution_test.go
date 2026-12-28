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
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

type accountV1 struct {
	Balance int64
	Owner   string
	State   Evolution
}

func writeV1(w *Writer, a accountV1) {
	w.Write(0, a.Owner)
	w.Write(1, a.Balance)
}

func readV1(r *Reader) accountV1 {
	return accountV1{Owner: Read[string](r, 0), Balance: Read[int64](r, 1)}
}

func accountState(a *accountV1) *Evolution { return &a.State }

func accountCodec(t *testing.T) Serializer[accountV1] {
	t.Helper()
	var reg Registry
	if err := RegisterEvolvable(&reg, 10002, 1, 1, writeV1, readV1, accountState); err != nil {
		t.Fatal(err)
	}
	return NewSerializer[accountV1](NewCodec(&reg))
}

func accountFrames(t *testing.T) map[string][]byte {
	t.Helper()
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	frames := make(map[string][]byte)
	for _, v := range pack.Vectors {
		if v.TypeID == 10002 {
			frames[v.ID], err = hex.DecodeString(v.FramedHex)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return frames
}

func TestJavaAccountEvolution(t *testing.T) {
	frames := accountFrames(t)
	v1 := accountCodec(t)
	input := frames["account-v2"]
	old, err := v1.Deserialize(input)
	if err != nil || old == nil || old.Owner != "Ada" || old.Balance != 42 || old.State.DataVersion() != 2 {
		t.Fatalf("old reader got %+v: %v", old, err)
	}
	clear(input)
	old.Balance = 43
	updated, err := v1.Serialize(*old)
	if err != nil || !bytes.Equal(updated, frames["account-v2-after-v1-edit"]) {
		t.Fatalf("v1 edit: %x, %v", updated, err)
	}
	t.Logf("edited frame %x", updated)

	// Reverse the Go declaration order and rename the owner. Only property
	// indexes determine the layout. A missing currency differs from "".
	type accountV2 struct {
		Name     string
		Currency *string
		Balance  int64
		State    Evolution
	}
	var reg Registry
	err = RegisterEvolvable(&reg, 10002, 2, 2, func(w *Writer, a accountV2) {
		w.Write(0, a.Name)
		w.Write(1, a.Balance)
		w.Write(2, a.Currency)
	}, func(r *Reader) accountV2 {
		a := accountV2{Name: Read[string](r, 0), Balance: Read[int64](r, 1)}
		if c, ok := ReadOptional[string](r, 2); ok {
			a.Currency = &c
		}
		return a
	}, func(a *accountV2) *Evolution { return &a.State })
	if err != nil {
		t.Fatal(err)
	}
	v2 := NewSerializer[accountV2](NewCodec(&reg))
	got, err := v2.Deserialize(updated)
	if err != nil || got == nil || got.Name != "Ada" || got.Balance != 43 || got.Currency == nil || *got.Currency != "EUR" || got.State.DataVersion() != 2 {
		t.Fatalf("new reader got %+v: %v", got, err)
	}
	if data, err := v2.Serialize(*got); err != nil || !bytes.Equal(data, updated) {
		t.Fatalf("v2 rewrite %x, %v", data, err)
	}
	legacy, err := v2.Deserialize(frames["account-v1"])
	if err != nil || legacy == nil || legacy.Currency != nil || legacy.Balance != 42 || legacy.State.DataVersion() != 1 {
		t.Fatalf("old record: %+v, %v", legacy, err)
	}
	upgraded, err := v2.Serialize(*legacy)
	if err != nil || !bytes.Equal(upgraded, []byte{0x15, 0x92, 0x9c, 1, 2, 0, 0x4e, 3, 'A', 'd', 'a', 1, 0x42, 42, 0x40}) {
		t.Fatalf("upgrade: %x, %v", upgraded, err)
	}
}

func TestEvolutionPreservesOpaqueBytes(t *testing.T) {
	s := accountCodec(t)
	// Non-canonical explicit small Long, compact true, empty string, and
	// an unknown nested portable type must retain their original encodings.
	for _, tail := range []string{"", "02420103610462", "03939c010000416040", "0357024d6147a21302", "0564"} {
		data, err := hex.DecodeString("15929c0103004e0341646101422a" + tail + "40")
		if err != nil {
			t.Fatal(err)
		}
		value, err := s.Deserialize(data)
		if err != nil || value == nil || value.State.DataVersion() != 3 {
			t.Fatalf("decode %x: %v", data, err)
		}
		actual, err := s.Serialize(*value)
		if err != nil || !bytes.Equal(actual, data) {
			t.Fatalf("changed %x to %x, %v", data, actual, err)
		}
		// Editing a known field must preserve the newer version and the
		// entire future suffix, even for fields unknown to this registry.
		value.Balance = 43
		edited, err := s.Serialize(*value)
		want, decodeErr := hex.DecodeString("15929c0103004e0341646101422b" + tail + "40")
		if err != nil || decodeErr != nil || !bytes.Equal(edited, want) {
			t.Fatalf("edited frame %x, want %x: %v", edited, want, err)
		}
		t.Logf("edited v3: %x", edited)
	}
	for _, tail := range []string{"025f00", "025e00", "0242010261", "024e05ff", "03610261"} {
		data, err := hex.DecodeString("15929c0103004e03416461" + tail + "40")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Deserialize(data); err == nil {
			t.Fatalf("accepted invalid future data %x", data)
		}
	}
}

func TestEvolutionSchemaGuards(t *testing.T) {
	v1 := accountCodec(t)
	frame := accountFrames(t)["account-v2"]
	value, err := v1.Deserialize(frame)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		RegisterEvolvable(&Registry{}, 10002, 1, -1, writeV1, readV1, accountState),
		RegisterEvolvable(&Registry{}, 10002, 1, 1, writeV1, readV1, nil),
		RegisterEvolvable(&Registry{}, 10002, 1, 1, nil, readV1, accountState),
		RegisterEvolvable(&Registry{}, 10002, 1, 1, writeV1, nil, accountState),
	} {
		if !errors.Is(err, errInvalid) {
			t.Fatalf("invalid schema: %v", err)
		}
	}
	for _, id := range []int32{10002, 10003} {
		var reg Registry
		if err = RegisterEvolvable(&reg, id, 1, 1, func(w *Writer, a accountV1) {
			writeV1(w, a)
			if id == 10002 {
				// Even an omitted field overlaps the remainder.
				w.Write(2, int64(0))
			}
		}, readV1, accountState); err != nil {
			t.Fatal(err)
		}
		if _, err = NewSerializer[accountV1](NewCodec(&reg)).Serialize(*value); !errors.Is(err, errInvalid) {
			t.Fatalf("expected schema conflict for %d, got %v", id, err)
		}
	}
	var reg Registry
	if err = RegisterEvolvable(&reg, 10002, 1, 1, writeV1, func(r *Reader) accountV1 {
		_ = Read[string](r, 2)
		return readV1(r)
	}, accountState); err != nil {
		t.Fatal(err)
	}
	if _, err = NewSerializer[accountV1](NewCodec(&reg)).Deserialize(frame); !errors.Is(err, errInvalid) {
		t.Fatalf("read beyond schema: %v", err)
	}
}

func TestEvolutionMissingState(t *testing.T) {
	var reg Registry
	if err := RegisterEvolvable(&reg, 10002, 1, 1, writeV1, readV1,
		func(*accountV1) *Evolution { return nil }); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[accountV1](NewCodec(&reg))
	if _, err := s.Deserialize(accountFrames(t)["account-v2"]); !errors.Is(err, errMissingEvolution) {
		t.Fatalf("missing read state: %v", err)
	}
	if _, err := s.Serialize(accountV1{}); !errors.Is(err, errMissingEvolution) {
		t.Fatalf("missing write state: %v", err)
	}
}

func TestEvolutionCombinedLimits(t *testing.T) {
	s := accountCodec(t)
	// Fill the entire budget with the record, a future property and its
	// elements. Adding a known field must now exceed the original budget.
	b, err := marshalFramed(object{typeID: 10002, version: 2, fields: []property{{2, make([]int32, maxItems-2)}}})
	if err != nil {
		t.Fatal(err)
	}
	record, err := s.Deserialize(b)
	if err != nil || record == nil {
		t.Fatalf("read full record: %v", err)
	}
	record.Owner = "Ada"
	if _, err = s.Serialize(*record); !errors.Is(err, errLimit) {
		t.Fatalf("combined item count: %v", err)
	}

	// The known string fits on its own, but not with the retained currency.
	record, err = s.Deserialize(accountFrames(t)["account-v2"])
	if err != nil || record == nil {
		t.Fatalf("read account: %v", err)
	}
	record.Owner = strings.Repeat("a", maxBytes-16)
	if _, err = s.Serialize(accountV1{Owner: record.Owner, Balance: record.Balance}); err != nil {
		t.Fatalf("known fields alone: %v", err)
	}
	if _, err = s.Serialize(*record); !errors.Is(err, errLimit) {
		t.Fatalf("combined byte size: %v", err)
	}
}

func TestOptionalProperty(t *testing.T) {
	for _, tc := range []struct {
		hex     string
		present bool
	}{
		{"15929c010140", false},
		{"15929c0101006440", false},
		{"15929c0101004e0040", true},
	} {
		var reg Registry
		if err := Register(&reg, 10002, 1, writeV1, func(r *Reader) accountV1 {
			if owner, ok := ReadOptional[string](r, 0); owner != "" || ok != tc.present {
				t.Fatalf("optional owner %q present=%v for %s", owner, ok, tc.hex)
			}
			return readV1(r)
		}); err != nil {
			t.Fatal(err)
		}
		s := NewSerializer[accountV1](NewCodec(&reg))
		if _, err := s.Deserialize(fromHex(t, tc.hex)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFutureContainerBudgets(t *testing.T) {
	s := accountCodec(t)
	// Root + owner + future field + logical slots use the whole budget, even
	// when a sparse array has no populated positions.
	for _, tag := range []int64{tSparseArray, tUniformSparseArray, tUniformArray, tUniformCollection} {
		record := appendPacked(fromHex(t, "15929c0103004e0341646102"), tag)
		if tag != tSparseArray {
			record = appendPacked(record, tInt64)
		}
		record = appendPacked(record, maxItems-3)
		if tag == tSparseArray || tag == tUniformSparseArray {
			record = appendPacked(record, -1)
		} else {
			record = append(record, make([]byte, maxItems-3)...)
		}
		record = appendPacked(record, -1)
		v, err := s.Deserialize(record)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Serialize(*v)
		if err != nil || !bytes.Equal(b, record) {
			t.Fatalf("full budget: %v", err)
		}
		v.Balance = 1
		if _, err = s.Serialize(*v); !errors.Is(err, errLimit) {
			t.Fatalf("combined budget: %v", err)
		}
	}
	var nested any = true
	for range maxDepth - 2 {
		nested = []any{nested}
	}
	frame, err := marshalFramed(object{typeID: 10002, version: 3, fields: []property{{2, nested}}})
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.Deserialize(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Serialize(*v); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSerializer[any](s.codec).Serialize([]any{*v}); !errors.Is(err, errLimit) {
		t.Fatalf("nested remainder escaped depth limit: %v", err)
	}
}
