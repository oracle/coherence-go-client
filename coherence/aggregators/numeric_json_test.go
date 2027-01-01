/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package aggregators

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

func numericPrepared[R any](t *testing.T, a Aggregator[R]) *PreparedResult[R] {
	t.Helper()
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	p, err := PrepareResult(a, "json", append([]byte{0x15}, raw...), nil)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func numericReply[R any](p *PreparedResult[R], raw string) (*R, error) {
	return p.DecodeJSON(append([]byte{0x15}, raw...))
}

func TestPublicJSONPrimitiveNumbers(t *testing.T) {
	id := extractors.Identity[int64]()
	longs := map[string]Aggregator[int64]{"LongMin": LongMin(id), "LongMax": LongMax(id), "LongSum": LongSum(id)}
	for name, a := range longs {
		t.Run(name, func(t *testing.T) {
			p := numericPrepared(t, a)
			for _, raw := range []string{"2305843009213693953", "-9223372036854775808", "9223372036854775807", "0"} {
				got, err := numericReply(p, raw)
				var want int64
				_ = json.Unmarshal([]byte(raw), &want)
				if err != nil || got == nil || *got != want {
					t.Fatalf("%s: %v %v", raw, got, err)
				}
			}
			for _, raw := range []string{`"7"`, `7.0`, `7e0`, `9223372036854775808`, `true`, `{}`, `[]`, `"NaN"`, `1 2`} {
				if _, err := numericReply(p, raw); err == nil {
					t.Fatalf("accepted %s", raw)
				}
			}
			if got, err := numericReply(p, "null"); err != nil || got != nil {
				t.Fatalf("null: %v %v", got, err)
			}
		})
	}
	ds := map[string]Aggregator[float64]{"DoubleMin": DoubleMin(id), "DoubleMax": DoubleMax(id), "DoubleSum": DoubleSum(id), "DoubleAverage": DoubleAverage(id)}
	for name, a := range ds {
		t.Run(name, func(t *testing.T) {
			p := numericPrepared(t, a)
			for _, tc := range []struct {
				raw  string
				want float64
			}{{"-2.5", -2.5}, {"7", 7}, {"-0.0", math.Copysign(0, -1)}, {`"NaN"`, math.NaN()}, {`"Infinity"`, math.Inf(1)}, {`"-Infinity"`, math.Inf(-1)}} {
				got, err := numericReply(p, tc.raw)
				if err != nil || got == nil || (!math.IsNaN(tc.want) && math.Float64bits(*got) != math.Float64bits(tc.want)) || (math.IsNaN(tc.want) && !math.IsNaN(*got)) {
					t.Fatalf("%s: %v %v", tc.raw, got, err)
				}
			}
			for _, raw := range []string{`"7"`, `"nan"`, `"+Infinity"`, `1e999`, `true`, `{}`, `[]`, `NaN`, `1 2`} {
				if _, err := numericReply(p, raw); err == nil {
					t.Fatalf("accepted %s", raw)
				}
			}
			if got, err := numericReply(p, "null"); err != nil || got != nil {
				t.Fatalf("null: %v %v", got, err)
			}
		})
	}
}

func TestPublicJSONNumericContainers(t *testing.T) {
	id := extractors.Identity[float64]()
	p := numericPrepared(t, Priority(0, 0, 0, Composite(LongSum(id), DoubleMax(id), Reduce[string](extractors.Identity[string]()))))
	got, err := numericReply(p, `[2305843009213693953,"-Infinity",{"entries":[{"key":"a","value":"Infinity"}]}]`)
	if err != nil || got == nil {
		t.Fatalf("%v %v", got, err)
	}
	if (*got)[0] != int64(2305843009213693953) || (*got)[1] != math.Inf(-1) {
		t.Fatalf("%#v", *got)
	}
	row := (*got)[2].(map[string]any)["entries"].([]any)[0].(map[string]any)
	if row["value"] != "Infinity" {
		t.Fatalf("application string converted: %#v", row)
	}
	g := numericPrepared(t, GroupBy(extractors.Identity[string](), DoubleMax(id)))
	group, err := numericReply(g, `{"entries":[{"key":"a","value":"Infinity"},{"key":"b","value":-0.0}]}`)
	if err != nil || group == nil || len(group.Entries) != 2 || group.Entries[0].Value != math.Inf(1) || !math.Signbit(group.Entries[1].Value) {
		t.Fatalf("%v %v", group, err)
	}
	nested := numericPrepared(t, Composite(GroupBy(extractors.Identity[string](), Composite(DoubleMax(id), LongSum(id)))))
	ng, err := numericReply(nested, `[{"entries":[{"key":"a","value":["NaN",7]}]}]`)
	if err != nil || ng == nil {
		t.Fatalf("%v %v", ng, err)
	}
	children := (*ng)[0].(map[string]any)["entries"].([]any)[0].(map[string]any)["value"].([]any)
	if !math.IsNaN(children[0].(float64)) || !reflect.DeepEqual(children[1], int64(7)) {
		t.Fatalf("%#v", children)
	}
	tuple := numericPrepared(t, GroupByMulti(DoubleMax(id), extractors.Identity[string](), extractors.Identity[int64]()))
	tg, err := numericReply(tuple, `{"entries":[{"key":["a",7],"value":"-Infinity"}]}`)
	if err != nil || tg == nil || tg.Entries[0].Value != math.Inf(-1) || tg.Entries[0].Key[1] != json.Number("7") {
		t.Fatalf("%v %v", tg, err)
	}
}

type numericLong int64
type numericDouble float64
type numericName string

func TestPublicJSONNumericCustomDestinations(t *testing.T) {
	id := extractors.Identity[int64]()
	l := numericPrepared(t, preparedAlias[numericLong]{LongSum(id)})
	if v, err := numericReply(l, "2305843009213693953"); err != nil || v == nil || *v != numericLong(2305843009213693953) {
		t.Fatalf("%v %v", v, err)
	}
	d := numericPrepared(t, preparedAlias[*numericDouble]{DoubleMax(id)})
	if v, err := numericReply(d, `"Infinity"`); err != nil || v == nil || *v == nil || !math.IsInf(float64(**v), 1) {
		t.Fatalf("%v %v", v, err)
	}
	list := numericPrepared(t, preparedAlias[[]numericLong]{Composite(LongSum(id), LongMax(id))})
	if v, err := numericReply(list, "[7,9]"); err != nil || v == nil || !reflect.DeepEqual(*v, []numericLong{7, 9}) {
		t.Fatalf("%v %v", v, err)
	}
	group := GroupBy(extractors.Identity[string](), DoubleMax(id))
	named := numericPrepared(t, preparedAlias[map[numericName]any]{group})
	if v, err := numericReply(named, `{"entries":[{"key":"a","value":"Infinity"}]}`); err != nil || v == nil {
		t.Fatalf("%v %v", v, err)
	}
	dynamic := numericPrepared(t, Composite(group))
	if v, err := numericReply(dynamic, `[{"Entries":[{"Key":"a","Value":"Infinity"}]}]`); err == nil || v != nil {
		t.Fatalf("%v %v", v, err)
	}
	for _, raw := range []string{
		`[{"@class":"math.BigInt","value":"1","entries":[]}]`,
		`[{"entries":[{"@class":"math.BigInt","value":"Infinity","key":"a"}]}]`,
		`[{"entries":[],"Entries":[]}]`,
	} {
		if v, err := numericReply(dynamic, raw); err == nil || v != nil {
			t.Fatalf("accepted %s: %v %v", raw, v, err)
		}
	}
}
