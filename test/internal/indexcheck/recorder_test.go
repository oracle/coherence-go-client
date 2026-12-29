/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package indexcheck

import (
	"fmt"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Model the top-level steps returned for a single filter. A residual entry
// scan can report the expected matches even when the index did no work.
const (
	ordered   = `{"extractor":"balance","ordered":true,"index":"Partitioned: Size=3"}`
	unordered = `{"extractor":"balance","ordered":false,"index":"Simple: Size=3"}`
	absent    = `{"extractor":".balance","ordered":false}`
)

func stage(pre, post int, lookups ...string) string {
	return fmt.Sprintf(`{"keySetSizePre":%d,"keySetSizePost":%d,"indexLookupRecords":[%s]}`, pre, post, strings.Join(lookups, ","))
}

func part(steps ...string) string { return `{"steps":[` + strings.Join(steps, ",") + `]}` }

func record(kind string, parts ...string) []byte {
	return []byte(`{"type":{"enum":"` + kind + `"},"results":[` + strings.Join(parts, ",") + `]}`)
}

func validate(data []byte, kind, property string, state State, total, matched int) error {
	var cost Cost
	if err := inspect(data, kind, property, state, total, &cost); err != nil || kind != aggregators.Trace {
		return err
	}
	return cost.Check(state, total, matched)
}

func TestRecord(t *testing.T) {
	for _, tc := range []struct {
		name, kind, property string
		state                State
		parts                []string
	}{
		{"estimate", aggregators.Explain, "balance", Ordered, []string{part(stage(5, 0, ordered))}},
		{"partials", aggregators.Trace, "balance", Ordered, []string{part(stage(3, 2, ordered, ordered)), part(stage(2, 1, ordered))}},
		{"scan", aggregators.Trace, "balance", Absent, []string{part(stage(5, 5, absent), stage(5, 3))}},
		{"two scans", aggregators.Trace, "balance", Absent, []string{part(stage(2, 2, absent), stage(2, 1)), part(stage(3, 3, absent), stage(3, 2))}},
		{"unordered", aggregators.Trace, "balance", Unordered, []string{part(stage(5, 3, unordered))}},
		{"identity", aggregators.Trace, "", Ordered, []string{part(stage(5, 3, strings.Replace(ordered, "balance", "{id}", 1)))}},
		{"legacy identity", aggregators.Trace, "", Ordered, []string{part(stage(5, 3, strings.Replace(ordered, "balance", "IdentityExtractor", 1)))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(record(tc.kind, tc.parts...), tc.kind, tc.property, tc.state, 5, 3); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRejectIncompleteOrMisleadingPlans(t *testing.T) {
	trace := func(steps ...string) []byte { return record(aggregators.Trace, part(steps...)) }
	for _, tc := range []struct {
		name  string
		state State
		data  []byte
	}{
		{"empty plan", Absent, record(aggregators.Trace)},
		{"wrong type", Ordered, record(aggregators.Explain, part(stage(5, 3, ordered)))},
		{"missing partial lookup", Ordered, record(aggregators.Trace, part(stage(5, 3, ordered)), part(stage(1, 0)))},
		{"wrong property", Ordered, trace(stage(5, 3, strings.Replace(ordered, "balance", "balanceDue", 1)))},
		{"missing ordered flag", Absent, trace(stage(5, 5, `{"extractor":"balance"}`))},
		{"missing add", Ordered, trace(stage(5, 5, absent))},
		{"unordered add", Ordered, trace(stage(5, 3, unordered))},
		{"missing removal", Absent, trace(stage(5, 5, ordered))},
		{"unexpected unordered index", Absent, trace(stage(5, 5, unordered))},
		{"no index", Unordered, trace(stage(5, 5, absent))},
		{"second lookup", Ordered, trace(stage(5, 3, ordered, unordered))},
		{"second partial", Ordered, record(aggregators.Trace, part(stage(2, 1, ordered)), part(stage(3, 2, unordered)))},
		{"incomplete candidates", Ordered, trace(stage(4, 3, ordered))},
		{"scan despite ordered flag", Ordered, trace(stage(5, 5, ordered), stage(5, 3))},
		{"partial scan", Ordered, record(aggregators.Trace, part(stage(2, 1, ordered)), part(stage(3, 3, ordered), stage(3, 2)))},
		{"unexpected reduction without index", Absent, trace(stage(5, 3, absent))},
		{"missing scan after removal", Absent, trace(stage(5, 5, absent))},
		{"incorrect scan matches", Absent, trace(stage(5, 5, absent), stage(5, 2))},
		{"missing scan on one owner", Absent, record(aggregators.Trace, part(stage(2, 2, absent)), part(stage(3, 3, absent), stage(3, 3)))},
		{"missing count", Ordered, trace(strings.Replace(stage(5, 3, ordered), `"keySetSizePost":3,`, "", 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(tc.data, aggregators.Trace, "balance", tc.state, 5, 3); err == nil {
				t.Fatalf("accepted %s", tc.data)
			}
		})
	}
}

func TestTransferTrace(t *testing.T) {
	if err := validate(record(aggregators.Explain, part(stage(5, 0, ordered), stage(5, 3))), aggregators.Explain, "balance", Ordered, 5, 3); err == nil {
		t.Fatal("unexpected scan step in EXPLAIN")
	}
	// 10 keys on the original owner, with 3 matches. The other
	// owner's index narrows 22 keys to 5 without a residual scan.
	trace := func(steps ...string) []byte {
		return record(aggregators.Trace, part(steps...), part(stage(22, 5, ordered)))
	}
	lookup := stage(10, 10, ordered)
	var got Cost
	if err := inspect(trace(lookup, stage(10, 3)), aggregators.Trace, "balance", Ordered, 32, &got); err != nil {
		t.Fatal(err)
	}
	if want := (Cost{Retained: 15, Scanned: 10, ScanMatches: 3}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if err := got.Check(Ordered, 32, 8); err == nil {
		t.Fatal("ordinary index checks must still reject a scan")
	}
	for name, data := range map[string][]byte{
		"scan before lookup":   trace(stage(10, 3), lookup),
		"second scan":          trace(lookup, stage(10, 3), stage(3, 3)),
		"disconnected scan":    trace(lookup, stage(9, 3)),
		"increasing count":     trace(lookup, stage(10, 11)),
		"missing scan count":   trace(lookup, `{"indexLookupRecords":[],"keySetSizePre":10}`),
		"missing scan records": trace(lookup, `{"keySetSizePre":10,"keySetSizePost":3}`),
		"repeated lookup":      trace(stage(5, 1, ordered), stage(5, 2, ordered)),
	} {
		t.Run(name, func(t *testing.T) {
			if err := inspect(data, aggregators.Trace, "balance", Ordered, 32, &Cost{}); err == nil {
				t.Fatalf("accepted %s", data)
			}
		})
	}
}

func TestComparePlans(t *testing.T) {
	build := func() *pof.QueryRecord {
		plan := &pof.QueryRecord{}
		plan.Type.Enum = aggregators.Trace
		index := "Simple: Footprint=1KB, Size=2"
		for _, bits := range [][]int64{{-1, 0, 0, 0, 0}, {0, -1, -1, -1, 1}} {
			plan.Results = append(plan.Results, pof.QueryPartial{
				PartitionSet: pof.PartitionSet{PartitionCount: 257, Bits: bits},
				Steps: []pof.QueryStep{{Filter: "AndFilter", IndexLookupRecords: []pof.IndexLookupRecord{
					{Extractor: "balance", Index: &index, Ordered: true}, {Extractor: "owner"}},
					SubSteps: []pof.QueryStep{{Filter: "GreaterFilter", KeySetSizePre: 5, KeySetSizePost: 3}},
				}},
			})
		}
		return plan
	}
	ref, native := build(), build()
	native.Results[0], native.Results[1] = native.Results[1], native.Results[0]
	step := &native.Results[1].Steps[0]
	step.DurationMillis = 1 << 34
	records := step.IndexLookupRecords
	*records[0].Index = "Simple: Footprint=2KB, Size=2"
	records[0], records[1] = records[1], records[0]
	if err := comparePlans(aggregators.Trace, native, ref); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*pof.QueryRecord){
		"ordered":   func(p *pof.QueryRecord) { p.Results[0].Steps[0].IndexLookupRecords[0].Ordered = false },
		"lookup":    func(p *pof.QueryRecord) { p.Results[0].Steps[0].IndexLookupRecords[0].Index = nil },
		"nested":    func(p *pof.QueryRecord) { p.Results[0].Steps[0].SubSteps[0].KeySetSizePost++ },
		"partition": func(p *pof.QueryRecord) { p.Results[0].PartitionSet.Bits[0]-- },
		"mode":      func(p *pof.QueryRecord) { p.Type.Enum = aggregators.Explain },
	} {
		bad := build()
		change(bad)
		if err := comparePlans(aggregators.Trace, bad, ref); err == nil {
			t.Errorf("missed %s disagreement", name)
		}
	}
	for name, word := range map[string]int64{"overlap": 1, "out of range": 2, "missing": 0} {
		bad := build()
		if name == "overlap" {
			bad.Results[1].PartitionSet.Bits[0] = word
		} else {
			bad.Results[1].PartitionSet.Bits[4] = word
		}
		if err := comparePlans(aggregators.Trace, bad, bad); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
