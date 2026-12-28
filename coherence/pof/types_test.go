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
	"time"
)

func TestBigInteger(t *testing.T) {
	limit := new(big.Int).Lsh(big.NewInt(1), 127)
	for _, n := range []*big.Int{nil, limit, new(big.Int).Not(limit), new(big.Int).Lsh(big.NewInt(-1), 129)} {
		if _, err := NewBigInteger(n); err == nil {
			t.Fatalf("accepted %v", n)
		}
	}
	// Each extra packed octet contributes seven magnitude bits after
	// the first six. Test either side of every change in encoded length.
	for bits := uint(6); bits < 127; bits += 7 {
		power := new(big.Int).Lsh(big.NewInt(1), bits)
		for _, n := range []*big.Int{power, new(big.Int).Sub(power, big.NewInt(1)), new(big.Int).Neg(power), new(big.Int).Not(power)} {
			src := new(big.Int).Set(n)
			value, err := NewBigInteger(src)
			if err != nil {
				t.Fatal(err)
			}
			src.SetInt64(0)
			value.BigInt().SetInt64(0)
			if value.String() != n.String() {
				t.Fatalf("lost ownership of %v", n)
			}
			keys := NewKeySerializer[BigInteger](nil)
			b, err := keys.Serialize(value)
			if err != nil {
				t.Fatal(err)
			}
			got, err := keys.Deserialize(b)
			if err != nil || got == nil || *got != value {
				t.Fatalf("%v: %x, %v, %v", n, b, got, err)
			}
		}
	}
	want := Map{{Key: BigIntegerOf(1), Value: BigIntegerOf(-1)}, {Key: int64(1), Value: BigInteger{}}}
	frame, err := Encode(want)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Decode(frame); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("map: %v, %v", got, err)
	}
}

func TestPrimitiveArrays(t *testing.T) {
	empty := []any{[]bool{}, []byte{}, []int16{}, []int32{}, []int64{}, []float32{}, []float64{}, []uint16{}, []any{}}
	frame, err := Encode(empty)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := Decode(frame); err != nil || !reflect.DeepEqual(v, empty) {
		t.Fatalf("empty arrays: %#v, %v", v, err)
	}
	for _, x := range empty {
		if _, err := NewKeySerializer[any](nil).Serialize(x); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("array key %T: %v", x, err)
		}
	}
	for _, h := range []string{"155844017f800001", "15584501fff8000000000001"} {
		data := fromHex(t, h)
		s := NewSerializer[any](nil)
		v, err := s.Deserialize(data)
		if err != nil {
			t.Fatal(err)
		}
		clear(data)
		b, err := s.Serialize(*v)
		if err != nil || !bytes.Equal(b, fromHex(t, h)) {
			t.Fatalf("changed NaN payload %s to %x: %v", h, b, err)
		}
	}
	a := []int64{0, math.MinInt64, math.MaxInt64, 0}
	frame, err = Encode(a[1:3])
	if err != nil {
		t.Fatal(err)
	}
	clear(a)
	got, err := Decode(frame)
	if err != nil {
		t.Fatal(err)
	}
	clear(got.([]int64))
	if again, err := Decode(frame); err != nil || !reflect.DeepEqual(again, []int64{math.MinInt64, math.MaxInt64}) {
		t.Fatalf("shared array: %v %v", again, err)
	}
}

func TestCalendar(t *testing.T) {
	local := time.Date(2026, 1, 1, 1, 2, 3, 5000007, time.FixedZone("east", 3600))
	utc, err := TimestampFromTime(local)
	if err != nil || utc.Date != (Date{2026, 1, 1}) || utc.Time != (Time{Minute: 2, Second: 3, Nanosecond: 5000007, Zone: ZoneUTC}) {
		t.Fatalf("%v %v", utc, err)
	}
	for _, v := range []any{
		Date{1900, 2, 29}, Date{2026, 4, 31}, Date{0, 0, 1}, Date{2026, 1, 0},
		Time{Hour: 24}, Time{Minute: -1}, Time{Second: 60, Nanosecond: 1}, Time{Nanosecond: 1e9},
		Time{Zone: 3}, Time{Zone: ZoneUTC, OffsetHour: 1}, Time{Zone: ZoneOffset, OffsetHour: 24}, Time{Zone: ZoneOffset, OffsetMinute: -1},
		Timestamp{Date: Date{2000, 2, 29}, Time: Time{Second: 61}}, Timestamp{},
	} {
		if _, err := Encode(v); err == nil {
			t.Fatalf("accepted %#v", v)
		}
	}
	frames := map[string]bool{}
	for _, v := range []any{Time{}, Time{Zone: ZoneUTC}, Time{Zone: ZoneOffset}, Time{Hour: 23, Minute: 59, Second: 60}, utc.Date, utc} {
		frame, err := Encode(v)
		if err != nil {
			t.Fatal(err)
		}
		if frames[string(frame.Bytes())] {
			t.Fatalf("collapsed zone: %v", v)
		}
		frames[string(frame.Bytes())] = true
		if got, err := Decode(frame); err != nil || got != v {
			t.Fatalf("%v: %v %v", v, got, err)
		}
		if _, err := NewKeySerializer[any](nil).Serialize(v); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("calendar key %T: %v", v, err)
		}
	}
	for _, v := range []any{utc.Date, utc.Time, utc, BigIntegerOf(1)} {
		if _, err := json.Marshal(v); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("JSON %T: %v", v, err)
		}
	}
}

func TestMalformedFutureTypes(t *testing.T) {
	packed := func(values ...int64) []byte {
		var data []byte
		for _, x := range values {
			data = appendPacked(data, x)
		}
		return data
	}
	invalid := [][]byte{
		packed(tUniformArray, tInt16, 1, -32769), packed(tUniformArray, tFloat32, -1),
		packed(tDate, 1900, 2, 29), packed(tDate, 2026, 13, 1), packed(tDate, 2026, 4, 31),
		packed(tYearMonthInterval, 0, -12), packed(tTime, 0, 60, 0, 0, 0), packed(tTime, 23, 59, 60, 1, 0),
		packed(tTime, 0, 0, 0, -1000000000, 0), packed(tTimestamp, 2000, 1, 1, 0, 0, 0, 1000, 0),
		packed(tTime, 0, 0, 0, 0, 2, -24, 0), packed(tTime, 0, 0, 0, 0, 2, 1, 60),
		packed(tTimeInterval, -1, -2, 0, 0), packed(tDayTimeInterval, -1, -1, 0, 0, 0),
		packed(tSparseArray, math.MaxInt32, -1), packed(tSparseArray, 1, 0, vNull),
		append(append([]byte{0x43}, bytes.Repeat([]byte{0x80}, 18)...), 4),
	}
	for _, hex := range []string{
		"584a0102", "584001808004", "5842018000", "58440100", "584d01c080", "584d01eda07f", "584d01f09d849e",
		"438000", "4f00021e", "511800000000", "51000000a80f01", "510000000003", "5100000000021800", "5100000000020040",
		"50000c", "5200414000", "540140000000", "594040", "5901016440", "59020064006440", "59020164006440", "590041",
	} {
		invalid = append(invalid, fromHex(t, hex))
	}
	var reg Registry
	read := func(*Reader) accountV1 {
		t.Fatal("application reader called for a malformed record")
		return accountV1{}
	}
	if err := RegisterEvolvable(&reg, 10002, 1, 1, writeV1, read, accountState); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[accountV1](NewCodec(&reg))
	for _, data := range invalid {
		if _, err := NewRawValue(append([]byte{fmtExt}, data...)); err == nil {
			t.Errorf("accepted root %x", data)
		}
		record := append(fromHex(t, "15929c0103004e0341646101422a024e0345555203"), data...)
		if _, err := s.Deserialize(append(record, 0x40)); err == nil {
			t.Errorf("accepted future %x", data)
		}
	}
}
