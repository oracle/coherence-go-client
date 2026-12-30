/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"reflect"
	"strings"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/aggregate-results.tsv
var aggregateFixtures string

func aggregatePair(t *testing.T, label string) ([]byte, []byte) {
	t.Helper()
	for _, line := range strings.Split(aggregateFixtures, "\n") {
		cols := strings.Fields(line)
		if len(cols) == 3 && cols[0] == label {
			j, err := hex.DecodeString(cols[1])
			if err != nil {
				t.Fatal(err)
			}
			p, err := hex.DecodeString(cols[2])
			if err != nil {
				t.Fatal(err)
			}
			return j, p
		}
	}
	t.Fatal("missing fixture", label)
	return nil, nil
}

func TestJSONArithmeticAggregates(t *testing.T) {
	id := extractors.Identity[int32]()
	sum := a.Sum(id)
	codec := pof.NewCodec(nil)
	j, p := aggregatePair(t, "sum")
	if got, err := decodeJSON[big.Rat](j, true); err != nil || got == nil || got.Cmp(big.NewRat(5, 1)) != 0 {
		t.Fatalf("sum %v: %v", got, err)
	}
	if got, err := NewSerializer[string]("json").Deserialize(j); err != nil || got == nil || *got != "5" {
		t.Fatalf("scalar %v: %v", got, err)
	}
	if got, err := a.DecodePOFResult(sum, codec, p); err != nil || got == nil || got.Cmp(big.NewRat(5, 1)) != 0 {
		t.Fatalf("POF sum %v: %v", got, err)
	}
	j, p = aggregatePair(t, "groups")
	group, err := a.DecodePOFResult(a.GroupBy(id, sum), codec, p)
	if err != nil || group == nil || len(group.Entries) != 2 {
		t.Fatalf("POF groups %v: %v", group, err)
	}
	if got, err := decodeJSON[a.AggregationResult[int32, big.Rat]](j, true); err != nil || !reflect.DeepEqual(group, got) {
		t.Fatalf("groups %v want %v: %v", got, group, err)
	}
	j, p = aggregatePair(t, "composite")
	if got, err := decodeJSON[[]any](j, true); err != nil || !reflect.DeepEqual(got, &[]any{2.0, *big.NewRat(5, 1)}) {
		t.Fatalf("composite %v: %v", got, err)
	}
	pair, err := a.DecodePOFResult(a.Composite(a.Count(), sum), codec, p)
	if err != nil || pair == nil || !reflect.DeepEqual((*pair)[1].(pof.Decimal).Rat(), *big.NewRat(5, 1)) {
		t.Fatalf("POF composite %v: %v", pair, err)
	}
	j, _ = aggregatePair(t, "bigint")
	if got, err := decodeJSON[[]any](j, true); err != nil || !reflect.DeepEqual(got, &[]any{*big.NewInt(9007199254740993), *big.NewInt(2)}) {
		t.Fatalf("repeated integers %v: %v", got, err)
	}
}

func TestCompositeAlias(t *testing.T) {
	request, err := json.Marshal(a.Composite(a.Count(), a.Count()))
	if err != nil || !strings.Contains(string(request), `"@class":"aggregator.CompositeAggregator"`) {
		t.Fatalf("%s: %v", request, err)
	}
	if _, err = json.Marshal(a.Count().AndThen(a.Count())); err == nil || !strings.Contains(err.Error(), "aggregators.Composite") {
		t.Fatalf("AndThen: %v", err)
	}
}

func TestJSONNestedArithmetic(t *testing.T) {
	frame := func(payload string) []byte { return append([]byte{jsonSerializationPrefix}, payload...) }
	value := frame(`{"entries":[{"key":"a","value":[{"value":"0.125","@class":"math.BigDec"},[{"@class":"math.BigInt","value":"9"}],null]}]}`)
	items, err := decodeJSON[a.AggregationResult[string, []any]](value, true)
	if err != nil || items == nil || len(items.Entries) != 1 || !reflect.DeepEqual(items.Entries[0].Value, []any{*big.NewRat(1, 8), []any{*big.NewInt(9)}, nil}) {
		t.Fatalf("nested aggregate %v: %v", items, err)
	}
	ordinary, err := NewSerializer[map[string]any]("json").Deserialize(value)
	var want map[string]any
	if err != nil || json.Unmarshal(value[1:], &want) != nil || !reflect.DeepEqual(ordinary, &want) {
		t.Fatalf("ordinary value %v: %v", ordinary, err)
	}
	for _, bad := range []string{`[{"@class":"math.BigDec","value":"bad"}]`, `[{"@class":"math.BigInt"}]`, `[{"@class":"math.BigInt","value":"3.5"}]`} {
		if got, err := decodeJSON[[]any](frame(bad), true); err == nil || got != nil {
			t.Errorf("accepted %s: %v", bad, got)
		}
	}
}
