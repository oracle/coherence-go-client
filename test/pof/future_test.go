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
	"errors"
	"fmt"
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
	s := pof.NewSerializer[account](pof.NewCodec(accountRegistry(t, 2)))
	checkFrames(t, futureCases, "d7ebdeda3ab1970c5e2a8053f687f1b904ca551da93f2e73148d8b3cb6c17165", func(name string, b []byte) {
		if want, ok := expected[name]; ok {
			checkTypedRoot(t, name, b, want)
		}
		switch name {
		case "sparse", "year_month", "time_interval", "day_time":
			if _, err := pof.NewSerializer[any](nil).Deserialize(b); !errors.Is(err, pof.ErrUnsupported) {
				t.Fatalf("%s should be opaque: %v", name, err)
			}
		}
		if !strings.HasPrefix(name, "suffix_") {
			return
		}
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
		t.Logf("edited future %s: %x", name, got)
	})
}
