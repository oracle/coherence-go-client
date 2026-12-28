/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	_ "embed"
	"encoding/hex"
	"math"
	"math/big"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/uniform.hex
var uniformCases string

func taggedValues(t *testing.T) map[string]any {
	t.Helper()
	large, ok := new(big.Int).SetString("1234567890123456789123456789", 10)
	if !ok {
		t.Fatal("invalid decimal fixture")
	}
	return map[string]any{
		"char": pof.Character('€'), "char_zero": pof.Character(0),
		"decimal":      pof.BigDecimal{Unscaled: pof.BigIntegerOf(12345600), Scale: 4, Bits: 64},
		"decimal64":    pof.BigDecimal{Unscaled: pof.BigIntegerOf(12345678900001), Scale: 5, Bits: 64},
		"decimal128":   pof.BigDecimal{Unscaled: mustBig(t, large), Scale: 9, Bits: 128},
		"objarray":     pof.ObjectArray{"one", int64(2), 1.5},
		"string_array": pof.ObjectArray{"a", "b"},
		"sparse":       pof.SparseArray{Length: 13, Entries: []pof.Field{{Index: 3, Value: "a"}, {Index: 12, Value: "b"}}},
	}
}

func intervalValues() map[string]any {
	return map[string]any{
		"year_month":    pof.YearMonthInterval{Years: 2, Months: 3},
		"time_interval": pof.TimeInterval{Hours: 4, Minutes: 5, Seconds: 6, Nanoseconds: 700},
		"day_time":      pof.DayTimeInterval{Days: 1, Hours: 4, Minutes: 5, Seconds: 6, Nanoseconds: 700},
	}
}

func uniformValues(t *testing.T) map[string]any {
	t.Helper()
	collection := func(typ pof.UniformType, values ...any) pof.UniformCollection {
		return pof.UniformCollection{ElementType: typ, Values: values}
	}
	strings := []any{"", "a", "π"}
	binary := []any{pof.Binary{10, 11}, pof.Binary{}}
	numbers := []any{pof.BigIntegerOf(1), mustBig(t, new(big.Int).Lsh(big.NewInt(1), 91))}
	nullable := []any{"before", nil, "after"}
	pairs := pof.Map{{Key: "a", Value: int64(0)}, {Key: "b", Value: int64(1<<53 + 1)}}
	return map[string]any{
		"strings":       collection(pof.UniformString, strings...),
		"integers":      collection(pof.UniformInteger, int32(-1), int32(0), int32(1), int32(math.MaxInt32)),
		"longs":         collection(pof.UniformLong, int64(-1), int64(0), int64(1<<53+1)),
		"chars":         collection(pof.UniformCharacter, pof.Character('a'), pof.Character('€'), pof.Character(0)),
		"flags":         collection(pof.UniformBoolean, false, true),
		"shorts":        collection(pof.UniformShort, int16(-1), int16(math.MaxInt16)),
		"octets":        collection(pof.UniformOctet, pof.Octet(255), pof.Octet(0)),
		"floats":        collection(pof.UniformFloat, float32(math.Copysign(0, -1)), float32(1.5)),
		"doubles":       collection(pof.UniformDouble, math.Inf(-1), 1.5),
		"binary":        collection(pof.UniformBinary, binary...),
		"big":           collection(pof.UniformBigInteger, numbers...),
		"empty":         collection(pof.UniformLong, []any{}...),
		"nullable":      nullable,
		"binaryArray":   pof.UniformArray{ElementType: pof.UniformBinary, Values: binary},
		"bigArray":      pof.UniformArray{ElementType: pof.UniformBigInteger, Values: numbers},
		"stringArray":   pof.UniformArray{ElementType: pof.UniformString, Values: strings},
		"nullableArray": pof.ObjectArray(nullable),
		"boxed":         []int32{-1, 0, 1, math.MaxInt32},
		"sparse":        pof.SparseArray{ElementType: pof.UniformString, Length: 18, Entries: []pof.Field{{Index: 2, Value: "a"}, {Index: 17, Value: ""}}},
		"keys":          pof.UniformMap{KeyType: pof.UniformString, Entries: pof.Map{{Key: "", Value: int32(1)}, {Key: "a", Value: int64(1)}, {Key: "b", Value: nil}}},
		"map":           pof.UniformMap{KeyType: pof.UniformString, ValueType: pof.UniformLong, Entries: pairs},
		"nullableMap":   append(pairs, pof.MapEntry{Key: "c", Value: nil}),
	}
}

func TestJavaUniformContainers(t *testing.T) {
	values := uniformValues(t)
	checkEdit := accountEditor(t)
	prefix, err := hex.DecodeString("15929c0103004e0341646101422a024e0345555203")
	if err != nil {
		t.Fatal(err)
	}
	checkFrames(t, uniformCases, "3b09e5ce6cf71033af94934d0e4c7f61fce364a0ebf7abdf60a920061262cb92", func(name string, b []byte) {
		v := values[name]
		checkTypedRoot(t, name, b, v)
		record := append(append(prefix, b[1:]...), 0x40)
		checkEdit("uniform", name, record, v)
		delete(values, name)
	})
	if len(values) != 0 {
		t.Fatal("missing uniform fixtures", values)
	}
}
