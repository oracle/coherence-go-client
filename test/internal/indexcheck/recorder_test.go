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

func TestRecord(t *testing.T) {
	for _, tc := range []struct {
		name, kind, property string
		state                State
		parts                []string
	}{
		{"estimate", aggregators.Explain, "balance", Ordered, []string{part(stage(5, 0, ordered))}},
		{"partials", aggregators.Trace, "balance", Ordered, []string{part(stage(3, 2, ordered, ordered)), part(stage(2, 1, ordered))}},
		{"scan", aggregators.Trace, "balance", Absent, []string{part(stage(5, 5, absent), stage(5, 3))}},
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
		{"missing count", Ordered, trace(strings.Replace(stage(5, 3, ordered), `"keySetSizePost":3,`, "", 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(tc.data, aggregators.Trace, "balance", tc.state, 5, 3); err == nil {
				t.Fatalf("accepted %s", tc.data)
			}
		})
	}
}
