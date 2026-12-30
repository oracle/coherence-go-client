/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	"math/big"
	"reflect"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestAggregateNullFields(t *testing.T) {
	key, _ := aggregatePair(t, "null-key")
	value, _ := aggregatePair(t, "null-sum")
	if got, err := decodeJSON[a.AggregationResult[int32, int64]](key, true); err == nil || got != nil {
		t.Fatalf("null key decoded as %v", got)
	}
	if got, err := decodeJSON[a.AggregationResult[string, big.Rat]](value, true); err == nil || got != nil {
		t.Fatalf("null result decoded as %v", got)
	}
	nullable, err := decodeJSON[a.AggregationResult[any, int64]](key, true)
	if err != nil || nullable == nil || len(nullable.Entries) != 1 || nullable.Entries[0].Key != nil || nullable.Entries[0].Value != 1 {
		t.Fatalf("nullable key %v: %v", nullable, err)
	}
	sums, err := decodeJSON[a.AggregationResult[string, *big.Rat]](value, true)
	if err != nil || sums == nil || len(sums.Entries) != 1 || sums.Entries[0].Key != "c" || sums.Entries[0].Value != nil {
		t.Fatalf("nullable sum %v: %v", sums, err)
	}
	for _, raw := range []string{`{"key":null,"value":false}`, `{"key":"","value":null}`, `{}`} {
		var pair a.Entry[string, bool]
		if json.Unmarshal([]byte(raw), &pair) == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	var valid a.Entry[string, bool]
	if err := json.Unmarshal([]byte(`{"key":"","value":false}`), &valid); err != nil || valid.Value || valid.Key != "" {
		t.Fatalf("zero: %v %v", valid, err)
	}
	var tuple a.TupleGroup[int32]
	if json.Unmarshal([]byte(`{"key":[1,2]}`), &tuple) == nil {
		t.Fatal("accepted missing tuple value")
	}
}

func TestAggregateIntegerIdentities(t *testing.T) {
	j, p := aggregatePair(t, "large")
	if got, err := decodeJSON[[]any](j, true); err != nil || !reflect.DeepEqual(got, &[]any{json.Number("9007199254740992"), json.Number("9007199254740993")}) {
		t.Fatalf("distinct %v: %v", got, err)
	}
	typed, err := a.DecodePOFResult(a.Distinct(extractors.Identity[int64]()), pof.NewCodec(nil), p)
	if err != nil || typed == nil || !reflect.DeepEqual(*typed, []int64{1 << 53, 1<<53 + 1}) {
		t.Fatalf("POF %v: %v", typed, err)
	}
	if got, err := decodeJSON[[]int64](j, true); err != nil || !reflect.DeepEqual(got, typed) {
		t.Fatalf("typed %v: %v", got, err)
	}
	ordinary, err := NewSerializer[[]any]("json").Deserialize(j)
	if err != nil || ordinary == nil || !reflect.DeepEqual(*ordinary, []any{float64(1 << 53), float64(1 << 53)}) {
		t.Fatalf("ordinary %v: %v", ordinary, err)
	}
	frame := append([]byte{jsonSerializationPrefix}, `{"entries":[{"key":-9007199254740992,"value":[9007199254740991,-9007199254740993,1.5,1e3,{"v":18446744073709551616}]}]}`...)
	nested, err := decodeJSON[a.AggregationResult[any, []any]](frame, true)
	want := a.Entry[any, []any]{Key: json.Number("-9007199254740992"), Value: []any{float64(9007199254740991), json.Number("-9007199254740993"), 1.5, 1000.0, map[string]any{"v": json.Number("18446744073709551616")}}}
	if err != nil || nested == nil || !reflect.DeepEqual(nested.Entries, []a.Entry[any, []any]{want}) {
		t.Fatalf("nested: %+v %v", nested, err)
	}
	if got, err := decodeJSON[any](append(j, '0'), true); err == nil || got != nil {
		t.Fatalf("trailing token accepted: %v", got)
	}
}
