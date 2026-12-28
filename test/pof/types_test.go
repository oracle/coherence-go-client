/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"math"
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func mustBig(t *testing.T, n *big.Int) pof.BigInteger {
	t.Helper()
	b, err := pof.NewBigInteger(n)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestJavaPrimitiveTypes(t *testing.T) {
	limit := new(big.Int).Lsh(big.NewInt(1), 127)
	leap := pof.Date{Year: 2000, Month: 2, Day: 29}
	zero := math.Copysign(0, -1)
	stamp, err := pof.TimestampFromTime(time.Unix(-1, 999999999))
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]any{
		"emptyBoolean": []bool{},
		"shortLimits":  []int16{math.MinInt16, -1, 0, math.MaxInt16},
		"longLimits":   []int64{math.MinInt64, -1, 0, 1<<53 + 1, math.MaxInt64},
		"floats":       []float32{float32(zero), 0, math.SmallestNonzeroFloat32, float32(math.Inf(1)), math.Float32frombits(0x7fc00000)},
		"doubles":      []float64{zero, 0, math.SmallestNonzeroFloat64, math.Inf(-1), math.Float64frombits(0x7ff8000000000000)},
		"chars":        []uint16{0, 127, 128, 2047, 2048, 65535, 0xd834, 0xdd1e, 0xd800},
		"minimum":      mustBig(t, new(big.Int).Neg(limit)),
		"maximum":      mustBig(t, new(big.Int).Sub(limit, big.NewInt(1))),
		"leap":         leap,
		"beforeEpoch":  stamp,
		"oneNano":      pof.Timestamp{Date: leap, Time: pof.Time{Nanosecond: 1, Zone: pof.ZoneUTC}},
	}
	checkFrames(t, typeCases, "195ca3c07339596b3ea190c8b3770f186caaa03e48f77439f547a9221565677c", func(name string, b []byte) {
		for i := range b {
			if _, err := pof.NewRawValue(b[:i]); err == nil {
				t.Fatalf("%s: accepted prefix of %d bytes", name, i)
			}
		}
		if name == "fields" {
			checkJavaFields(t, b, leap)
			return
		}
		checkTypedRoot(t, name, b, expected[name])
	})
}

func checkTypedRoot(t *testing.T, name string, b []byte, expected any) {
	t.Helper()
	frame, err := pof.Encode(expected)
	if err != nil || !bytes.Equal(frame.Bytes(), b) {
		t.Fatalf("%s: encoded %x, want %x, %v", name, frame.Bytes(), b, err)
	}
	got, err := pof.Decode(frame)
	if err != nil || reflect.TypeOf(got) != reflect.TypeOf(expected) {
		t.Fatalf("%s: decoded %T want %T, %v", name, got, expected, err)
	}
	// Compare bits through re-encoding, including signed zero and NaNs.
	data, err := pof.NewSerializer[any](nil).Serialize(got)
	if err != nil || !bytes.Equal(data, b) {
		t.Fatalf("%s: re-encoded %x, want %x, %v", name, data, b, err)
	}
}

// The Java peer writes all 8 primitive arrays followed by BigInteger and
// calendar properties. Index 14 is omitted and 15 is an explicit null.
func checkJavaFields(t *testing.T, b []byte, leap pof.Date) {
	t.Helper()
	type record struct{ Fields [17]any }
	offset := pof.Time{Hour: 12, Minute: 34, Second: 56, Nanosecond: 123456789, Zone: pof.ZoneOffset, OffsetHour: -3, OffsetMinute: 30}
	want := record{[17]any{
		[]bool{false, true}, []byte{255, 0}, []int16{-1, 0}, []int32{-1, 0},
		[]int64{math.MinInt64, math.MaxInt64},
		[]float32{float32(math.Copysign(0, -1)), math.SmallestNonzeroFloat32},
		[]float64{math.Inf(-1), math.Float64frombits(0x7ff8000000000000)},
		[]uint16{'a', 0, '€', 0xd834, 0xdd1e}, pof.BigIntegerOf(0), pof.BigIntegerOf(1),
		leap, offset, pof.Timestamp{Date: leap, Time: offset}, []bool{}, nil, nil,
		pof.Timestamp{Date: leap, Time: pof.Time{Hour: 4, Minute: 5, Second: 6}},
	}}
	var reg pof.Registry
	err := pof.Register(&reg, 10006, 0, func(w *pof.Writer, x record) {
		for i, v := range x.Fields {
			if i != 14 {
				w.Write(int32(i), v)
			}
		}
	}, func(r *pof.Reader) record {
		var x record
		for i := range x.Fields {
			x.Fields[i] = pof.Read[any](r, int32(i))
		}
		return x
	})
	if err != nil {
		t.Fatal(err)
	}
	s := pof.NewSerializer[record](pof.NewCodec(&reg))
	decoded, err := s.Deserialize(b)
	if err != nil || decoded == nil {
		t.Fatalf("read Java record: %v", err)
	}
	for _, v := range []record{want, *decoded} {
		actual, err := s.Serialize(v)
		if err != nil || !bytes.Equal(actual, b) {
			t.Fatalf("properties %x, want %x: %v", actual, b, err)
		}
	}
}
