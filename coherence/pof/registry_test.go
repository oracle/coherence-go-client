/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"encoding/hex"
	"errors"
	"sync"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

type customerKey struct {
	ID     int64
	Tenant string
}

func writeKey(w *Writer, key customerKey) {
	w.Write(0, key.Tenant)
	w.Write(1, key.ID)
}

func readKey(r *Reader) customerKey {
	return customerKey{Read[int64](r, 1), Read[string](r, 0)}
}

func TestRegisteredKey(t *testing.T) {
	var registry Registry
	before := NewSerializer[customerKey](NewCodec(&registry))
	if err := Register(&registry, 10001, 0, writeKey, readKey); err != nil {
		t.Fatal(err)
	}
	codec := NewCodec(&registry)
	after := NewSerializer[customerKey](codec)
	key := customerKey{9007199254740993, "west"}
	data, err := after.Serialize(key)
	if err != nil {
		t.Fatal(err)
	}
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	var want string
	for _, v := range pack.Vectors {
		if v.ID == "composite-key" {
			want = v.FramedHex
		}
	}
	if hex.EncodeToString(data) != want {
		t.Fatalf("noncanonical key %x, want %s", data, want)
	}
	if _, err := before.Serialize(key); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("registry changed after snapshot: %v", err)
	}
	if _, err := before.Deserialize(data); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unknown type: %v", err)
	}
	if _, err := NewSerializer[string](codec).Deserialize(data); !errors.Is(err, errInvalid) {
		t.Fatalf("unexpected target: %v", err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			got, err := after.Deserialize(data)
			if err != nil || got == nil || *got != key {
				t.Errorf("decoded key %+v, %v", got, err)
			}
		})
	}
	wg.Wait()
}

func TestWriteObject(t *testing.T) {
	var w Writer
	w.Write(0, "west")
	w.WriteObject(1, int64(0))
	w.WriteObject(2, int32(1))
	w.WriteObject(3, false)
	w.WriteObject(4, true)
	w.WriteObject(5, (*string)(nil))
	w.WriteObject(6, nil)
	w.Write(7, int32(0)) // primitive zero is still omitted
	want := []any{"west", int64(0), int32(1), false, true, nil, nil}
	if w.err != nil || len(w.obj.fields) != len(want) {
		t.Fatalf("properties %v: %v", w.obj.fields, w.err)
	}
	for i, field := range w.obj.fields {
		if int(field.index) != i || field.value != want[i] {
			t.Fatalf("property %d: %+v, want %#v", i, field, want[i])
		}
	}
	w.WriteObject(7, int32(1))
	if w.err == nil {
		t.Fatal("reused index of omitted primitive")
	}
}

func TestLongPropertyEncoding(t *testing.T) {
	var registry Registry
	if err := Register(&registry, 10001, 0, writeKey, readKey); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[customerKey](NewCodec(&registry))
	for n, suffix := range map[int64]string{-1: "016840", 0: "40", 1: "016a40", 22: "017f40", 23: "01421740"} {
		key := customerKey{n, "west"}
		data, err := s.Serialize(key)
		if err != nil || hex.EncodeToString(data) != "15919c0100004e0477657374"+suffix {
			t.Fatalf("key %v: %x %v", key, data, err)
		}
		decoded, err := s.Deserialize(data)
		if err != nil || decoded == nil || *decoded != key {
			t.Fatalf("got %+v, %v", decoded, err)
		}
		boxed, err := NewSerializer[int64](nil).Serialize(n)
		if err != nil || len(boxed) < 3 || boxed[1] != 0x42 {
			t.Fatalf("boxed long %x, %v", boxed, err)
		}
	}
}

func TestRegistrationErrors(t *testing.T) {
	var registry Registry
	if err := Register(&registry, 10001, 0, writeKey, readKey); err != nil {
		t.Fatal(err)
	}
	type other struct{}
	for _, err := range []error{
		Register(nil, 10002, 1, writeKey, readKey),
		Register(&registry, 10002, 1, writeKey, readKey),
		Register(&registry, 10001, 1, func(*Writer, other) {}, func(*Reader) other { return other{} }),
		Register(&Registry{}, 21, 0, writeKey, readKey),
		Register(&Registry{}, 10002, -1, writeKey, readKey),
		Register(&Registry{}, 10002, 0, nil, readKey),
		Register(&Registry{}, 10002, 0, writeKey, nil),
		Register(&Registry{}, 10003, 0, func(*Writer, int) {}, func(*Reader) int { return 0 }),
	} {
		if err == nil {
			t.Fatal("accepted invalid registration")
		}
	}
	var invalid Registry
	if err := Register(&invalid, 10001, 0, func(w *Writer, k customerKey) {
		w.Write(0, k.Tenant)
		w.Write(0, k.ID)
	}, readKey); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSerializer[customerKey](NewCodec(&invalid)).Serialize(customerKey{}); !errors.Is(err, errInvalid) {
		t.Fatalf("duplicate property: %v", err)
	}
}

func TestPortableVersions(t *testing.T) {
	type account struct {
		Balance  int64
		Currency string
	}
	var reg Registry
	if err := Register(&reg, 10002, 2, func(w *Writer, a account) {
		w.Write(1, a.Balance)
		w.Write(2, a.Currency)
	}, func(r *Reader) account {
		if r.Version() > 2 {
			t.Error("unexpected newer version")
		}
		return account{Read[int64](r, 1), Read[string](r, 2)}
	}); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[account](NewCodec(&reg))
	for _, tc := range []struct {
		hex     string
		value   account
		problem error
	}{
		{"15929c0101004e0341646101422a40", account{42, ""}, nil},
		{"15929c0102004e0341646101422a024e0345555240", account{42, "EUR"}, nil},
		{"15929c010301422a40", account{}, ErrUnsupported},
		{"15929c010201412a40", account{}, errInvalid},
	} {
		data, err := hex.DecodeString(tc.hex)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.Deserialize(data)
		if !errors.Is(err, tc.problem) || (tc.problem == nil && (got == nil || *got != tc.value)) {
			t.Fatalf("%s: got %+v, %v", tc.hex, got, err)
		}
	}
}

func TestTypedBuiltins(t *testing.T) {
	s := NewSerializer[int](nil)
	if s.Format() != "pof" {
		t.Fatal(s.Format())
	}
	data, err := s.Serialize(42)
	if err != nil || hex.EncodeToString(data) != "15412a" {
		t.Fatalf("integer: %x %v", data, err)
	}
	got, err := s.Deserialize(data)
	if err != nil || got == nil || *got != 42 {
		t.Fatalf("int: %v %v", got, err)
	}
	if _, err := NewSerializer[int64](nil).Deserialize(data); !errors.Is(err, errInvalid) {
		t.Fatalf("integer accepted as long: %v", err)
	}
	if _, err := s.Deserialize([]byte{0x15}); err == nil {
		t.Fatal("empty root")
	}
	for _, absent := range [][]byte{nil, {0x15, 0x64}} {
		if v, err := s.Deserialize(absent); v != nil || err != nil {
			t.Fatalf("expected nil, got %v, %v", v, err)
		}
	}
}
