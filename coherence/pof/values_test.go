/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"
)

func TestPOFValueWidths(t *testing.T) {
	values := []struct {
		v    any
		wire string
	}{
		{int16(1), "154001"}, {int32(1), "154101"}, {int64(1), "154201"}, {true, "154a01"},
		{float32(1), "15443f800000"}, {float64(1), "15453ff0000000000000"},
		{Octet(1), "154b01"}, {Octet(255), "154bff"}, {Binary{255}, "154c01ff"}, {[]byte{255}, "15584b01ff"},
		{[]int32{0, 1}, "155841020001"}, {Compact{int32(1)}, "156a"}, {Compact{int32(-1)}, "1568"}, {Compact{int32(22)}, "157f"},
		{Compact{false}, "1560"}, {Compact{true}, "1561"}, {Compact{""}, "1562"}, {Compact{[]any{}}, "1563"},
		{Compact{math.Inf(1)}, "1565"}, {Compact{math.Inf(-1)}, "1566"}, {Compact{math.NaN()}, "1567"},
	}
	for _, tc := range values {
		v, err := Encode(tc.v)
		if err != nil || hex.EncodeToString(v.Bytes()) != tc.wire {
			t.Fatalf("encode %T %#v: %x, %v", tc.v, tc.v, v.Bytes(), err)
		}
		got, err := Decode(v)
		if err != nil {
			t.Fatal(err)
		}
		if tc.wire == "1567" {
			if !math.IsNaN(got.(Compact).Value.(float64)) {
				t.Fatal(got)
			}
		} else if !reflect.DeepEqual(got, tc.v) {
			t.Fatalf("%s decoded as %T %#v", tc.wire, got, got)
		}
	}
}

func TestPOFUnboundRecords(t *testing.T) {
	key := UserType{10001, 0, []Field{{0, "west"}, {1, int64(1<<53 + 1)}}}
	frame, err := Encode(key)
	if err != nil || hex.EncodeToString(frame.Bytes()) != "15919c0100004e04776573740142818080808080802040" {
		t.Fatalf("S1 key: %x %v", frame.Bytes(), err)
	}
	record := UserType{10003, 1, []Field{{0, key}, {1, Compact{int32(0)}}, {2, false}, {math.MaxInt32 - 1, nil}}}
	labels := Map{{int32(1), "integer"}, {int64(1), "long"}, {nil, record}, {Binary{1}, Octet(255)}}
	list := []any{key, Map{{"labels", labels}}, []any{nil, float32(.1), float64(1), []byte{7}}}
	frame, err = Encode(list)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(frame)
	if err != nil || !reflect.DeepEqual(got, list) {
		t.Fatalf("nested data = %#v, %v", got, err)
	}
	again, err := Encode(got)
	if err != nil || !bytes.Equal(frame.Bytes(), again.Bytes()) {
		t.Fatalf("changed nested frame: %x: %v", again.Bytes(), err)
	}
	typed := NewSerializer[any](nil)
	if _, err = typed.Serialize(list); !errors.Is(err, ErrUnsupported) {
		t.Fatal("unbound record entered typed serializer", err)
	}
	if _, err = typed.Deserialize(frame.Bytes()); !errors.Is(err, ErrUnsupported) {
		t.Fatal("unregistered record decoded by typed serializer", err)
	}
	var reg Registry
	if err = Register(&reg, 10001, 0, writeKey, readKey); err != nil {
		t.Fatal(err)
	}
	bound := NewSerializer[[]any](NewCodec(&reg))
	nested := []any{Map{{"key", customerKey{Tenant: "west", ID: 1<<53 + 1}}}, Compact{int32(1)}, Compact{false}, Binary{0}, Octet(0), []byte{0}}
	data, err := bound.Serialize(nested)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := bound.Deserialize(data)
	if err != nil || decoded == nil || !reflect.DeepEqual(*decoded, nested) {
		t.Fatalf("registered map value: %v %v", decoded, err)
	}
	c, err := NewSerializer[Compact](nil).Deserialize([]byte{fmtExt, 0x6a})
	if err != nil || c == nil || c.Value != int32(1) {
		t.Fatalf("explicit compact: %v, %v", c, err)
	}
	for _, v := range []any{key, Compact{true}, labels, Binary{7}, Octet(1)} {
		if _, err := json.Marshal(v); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("JSON accepted %T: %v", v, err)
		}
	}
	for _, v := range []any{key, Compact{true}, labels, Binary{7}, []int32{2}} {
		if _, err := NewKeySerializer[any](nil).Serialize(v); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("accepted %T key: %v", v, err)
		}
	}
}

func TestPOFInvalidValues(t *testing.T) {
	cyclic := Map{{"a", nil}}
	cyclic[0].Value = cyclic
	for _, v := range []any{cyclic, Compact{int32(-2)}, Compact{int32(23)}, Compact{float64(1)}, Compact{"x"}, Compact{[]any{1}},
		Map{{1, "a"}, {int32(1), "b"}}, Map{{[]any{}, 1}}, Map{{Compact{true}, 1}}, Map{{Binary{1}, 1}, {Binary{1}, nil}},
		UserType{TypeID: 999}, UserType{TypeID: 10001, Version: -1}, UserType{10001, 0, []Field{{-1, nil}}},
		UserType{10001, 0, []Field{{math.MaxInt32, nil}}}, UserType{10001, 0, []Field{{1, nil}, {1, nil}}}, UserType{10001, 0, []Field{{2, nil}, {1, nil}}},
	} {
		if _, err := Encode(v); err == nil {
			t.Fatalf("accepted %T", v)
		}
	}
	if _, err := Decode(RawValue{}); err == nil {
		t.Fatal("zero frame")
	}
	for _, wire := range []string{"155b02410164410164", "155b01550064", "155b016164"} {
		raw, err := NewRawValue(fromHex(t, wire))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = Decode(raw); err == nil {
			t.Fatalf("decoded invalid application map %s", wire)
		}
	}
	var w Writer
	w.Write(math.MaxInt32, 0)
	var r Reader
	Read[int](&r, math.MaxInt32)
	if w.err == nil || r.err == nil {
		t.Fatal("accepted reserved Java property index")
	}
}

func TestPOFForwardingBoundaries(t *testing.T) {
	for _, root := range []string{"5700", "4d61", "47a21302", "939c010000570355014d614dc2a347a2130240"} {
		frame, err := NewRawValue(fromHex(t, "15"+root))
		if err != nil {
			t.Fatal(root, err)
		}
		value, err := Decode(frame)
		if err != nil {
			t.Fatal(root, err)
		}
		again, err := Encode(value)
		if err != nil || !bytes.Equal(again.Bytes(), frame.Bytes()) {
			t.Fatalf("round trip %s: %x, %v", root, again.Bytes(), err)
		}
	}
	for _, ch := range []rune{0, 127, 128, 0x7ff, 0x800, 0x20ac, 0xffff} {
		frame := append([]byte{0x15, 0x57, 2, 0x4d}, string(ch)...)
		if _, err := NewRawValue(append(frame, 0x64)); err != nil {
			t.Fatal(ch, err)
		}
	}
	for _, root := range []string{"4b", "4d", "4dc080", "4dc241", "4de08080", "4de282", "4700", "48800000", "49008000",
		"49" + strings.Repeat("ff", 19) + "0100", "57", "5740", "57016464", "570264", "57014dff", "570150", "57014700",
		"939c0100bfffffff0f6440", strings.Repeat("5701", maxDepth) + "64"} {
		if _, err := NewRawValue(fromHex(t, "15"+root)); err == nil {
			t.Fatal("accepted", root)
		}
	}
}

func TestRawDecimalBounds(t *testing.T) {
	for _, tc := range []struct {
		tag              byte
		digits, maxScale int64
	}{{0x47, 7, 96}, {0x48, 16, 384}, {0x49, 34, 6144}} {
		limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(tc.digits), nil)
		for _, sign := range []int64{1, -1} {
			for _, step := range []int64{0, 1} {
				// Pack abs(n) for positive n, abs(n)-1 for negative n.
				n := new(big.Int).Sub(limit, big.NewInt(step))
				var prefix byte
				if sign < 0 {
					n.Sub(n, big.NewInt(1))
					prefix = 0x40
				}
				prefix |= byte(n.Uint64() & 63)
				buf := []byte{0x15, tc.tag}
				for n.Rsh(n, 6); n.Sign() != 0; n.Rsh(n, 7) {
					buf = append(buf, prefix|0x80)
					prefix = byte(n.Uint64() & 127)
				}
				buf = append(buf, prefix)
				for _, scale := range []int64{-tc.maxScale, 1 - tc.maxScale, tc.maxScale, tc.maxScale + 1} {
					_, err := NewRawValue(appendPacked(buf, scale))
					want := step == 1 && scale > -tc.maxScale && scale <= tc.maxScale
					if (err == nil) != want {
						t.Fatalf("decimal %x scale %d: %v", buf, scale, err)
					}
				}
			}
		}
	}
}
