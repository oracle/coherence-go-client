/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/future.hex
var futureCases string

//go:embed testdata/types.hex
var typeCases string

// Keep the Java generator order for its independent readback of Go edits.
func checkFrames(t *testing.T, cases, digest string, visit func(string, []byte)) {
	t.Helper()
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(cases))); got != digest {
		t.Fatalf("fixture digest %s, want %s", got, digest)
	}
	for line := range strings.Lines(cases) {
		name, data, _ := strings.Cut(strings.TrimSpace(line), " ")
		b, err := hex.DecodeString(data)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := pof.NewRawValue(b)
		if err != nil || !bytes.Equal(b, raw.Bytes()) {
			t.Errorf("%s: forwarding: %v", name, err)
			continue
		}
		visit(name, b)
	}
}

func TestFutureFields(t *testing.T) {
	expected := map[string]any{
		"plain": "abc", "nul": "a\x00b", "emoji": "a🥁b", "bmp": "a€b",
		"list": []any{int64(1), int64(2)}, "binary": pof.Binary{1, 2},
		"double_nan":    math.Float64frombits(0x7ff8000000000000),
		"mixed_map":     pof.Map{{Key: "a", Value: []any{int32(1), int64(2)}}},
		"boolean_array": []bool{true, false}, "byte_array": []byte{1, 2},
		"short_array": []int16{1, 5}, "int_array": []int32{1, 5},
		"long_array": []int64{4, 5000000000}, "float_array": []float32{1.25, 2.5},
		"double_array": []float64{1.25, 2.5}, "char_array": []uint16{'a', 'b'},
		"bigint":          mustBig(t, new(big.Int).Lsh(big.NewInt(1), 91)),
		"negative_bigint": mustBig(t, new(big.Int).Lsh(big.NewInt(-1), 112)),
		"zero_bigint":     pof.BigInteger{},
		"date":            pof.Date{Year: 2026, Month: 1, Day: 2},
		"time":            pof.Time{Hour: 3, Minute: 4, Second: 5, Zone: pof.ZoneUTC},
		"timestamp":       pof.Timestamp{Date: pof.Date{Year: 2026, Month: 1, Day: 2}, Time: pof.Time{Hour: 3, Minute: 4, Second: 5, Nanosecond: 123000000, Zone: pof.ZoneUTC}},
	}
	maps.Copy(expected, taggedValues(t))
	maps.Copy(expected, intervalValues())
	if len(expected) != 33 {
		t.Fatal("expected 33 future field values")
	}
	checkEdit := accountEditor(t)
	checkFrames(t, futureCases, "d7ebdeda3ab1970c5e2a8053f687f1b904ca551da93f2e73148d8b3cb6c17165", func(name string, b []byte) {
		if root, ok := strings.CutPrefix(name, "suffix_"); ok {
			checkEdit("future", name, b, expected[root])
			return
		}
		checkTypedRoot(t, name, b, expected[name])
	})
}

// The Java v3 reader must see the same property bytes whether Go updates
// through the v2 schema with an opaque suffix or builds a typed v3 record.
func accountEditor(t *testing.T) func(string, string, []byte, any) {
	t.Helper()
	s := pof.NewSerializer[account](pof.NewCodec(accountRegistry(t, 2)))
	type accountV3 struct {
		Owner    string
		Balance  int64
		Currency string
		Extra    any
	}
	var registry pof.Registry
	err := pof.Register(&registry, 10002, 3, func(w *pof.Writer, v accountV3) {
		w.Write(0, v.Owner)
		w.Write(1, v.Balance)
		w.Write(2, v.Currency)
		w.WriteObject(3, v.Extra)
	}, func(r *pof.Reader) accountV3 {
		return accountV3{pof.Read[string](r, 0), pof.Read[int64](r, 1), pof.Read[string](r, 2), pof.Read[any](r, 3)}
	})
	if err != nil {
		t.Fatal(err)
	}
	typed := pof.NewSerializer[accountV3](pof.NewCodec(&registry))
	return func(group, name string, b []byte, extra any) {
		t.Helper()
		buf := bytes.Clone(b)
		a, err := s.Deserialize(buf)
		clear(buf)
		if err != nil || a == nil || a.State.DataVersion() != 3 || a.Owner != "Ada" || a.Balance != 42 || a.Currency == nil || *a.Currency != "EUR" {
			t.Fatalf("%s: %+v, %v", name, a, err)
		}
		same, err := s.Serialize(*a)
		if err != nil || !bytes.Equal(same, b) {
			t.Fatalf("%s: round trip %x, %v", name, same, err)
		}
		a.Balance = 43
		want := bytes.Replace(b, []byte{1, 0x42, 42}, []byte{1, 0x42, 43}, 1)
		got, err := s.Serialize(*a)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: edit %x, want %x, %v", name, got, want, err)
		}
		// The same edit without either schema must preserve the exact tail.
		raw, err := pof.NewRawValue(b)
		if err != nil {
			t.Fatal(err)
		}
		balance, err := pof.Encode(int64(43))
		if err != nil {
			t.Fatal(err)
		}
		edited, err := raw.WithProperty(&balance, 1)
		if err != nil || !bytes.Equal(edited.Bytes(), got) {
			t.Fatalf("%s: raw edit %x, %v", name, edited.Bytes(), err)
		}
		later, found, err := edited.Property(3)
		if err != nil || !found {
			t.Fatalf("%s: missing future property: %v", name, err)
		}
		original, found, err := raw.Property(3)
		if err != nil || !found || !bytes.Equal(original.Bytes(), later.Bytes()) {
			t.Fatalf("%s: changed future property: %v", name, err)
		}
		rebuilt, err := typed.Serialize(accountV3{"Ada", 43, "EUR", extra})
		if err != nil || !bytes.Equal(got, rebuilt) {
			t.Fatalf("%s: typed edit %x, want %x, %v", name, rebuilt, got, err)
		}
		read, err := typed.Deserialize(got)
		if err != nil || read == nil {
			t.Fatalf("%s: typed read %v", name, err)
		}
		again, err := typed.Serialize(*read)
		if err != nil || !bytes.Equal(again, got) {
			t.Fatalf("%s: typed readback %x, want %x, %v", name, again, got, err)
		}
		t.Logf("edited %s %s: %x", group, name, got)
	}
}
