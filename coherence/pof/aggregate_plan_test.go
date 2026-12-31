/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
	"testing"
)

func TestFinalAggregateRecorderNesting(t *testing.T) {
	record := object{typeID: 251, fields: []property{{0, int32(0)}}}
	for _, wrapped := range []bool{false, true} {
		value := record
		if wrapped {
			value = object{typeID: 39, fields: []property{{10, record}}}
		}
		frame, err := marshalFramed(value)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := AggregatePlan(frame)
		if wrapped {
			if err == nil {
				t.Fatal("accepted a wrapped recorder")
			}
		} else if err != nil || plan == nil || plan.Kind != "record" || plan.Mode != "EXPLAIN" {
			t.Fatalf("standalone: %v %v", plan, err)
		}
	}
}

func TestAggregateReducerScopes(t *testing.T) {
	key, err := marshalFramed("a")
	if err != nil {
		t.Fatal(err)
	}
	selected := map[string]struct{}{string(key[1:]): {}}
	reducer := func() *ctl.Aggregate { return &ctl.Aggregate{Kind: "reducer"} }
	first, second := Map{{"a", int32(7)}}, Map{{"a", nil}}
	for _, tc := range []struct {
		name  string
		plan  *ctl.Aggregate
		value any
		valid bool
	}{
		{"nullable projection", reducer(), second, true},
		{"empty reducer", reducer(), object{typeID: 17}, true},
		{"unrelated object", reducer(), object{typeID: 12000}, false},
		{"unexpected key", reducer(), Map{{"b", int32(7)}}, false},
		{"group scope", &ctl.Aggregate{Kind: "group", Child: reducer()}, Map{{"one", first}, {"two", second}}, false},
		{"independent scopes", &ctl.Aggregate{Kind: "composite", Parts: []*ctl.Aggregate{reducer(), reducer()}}, []any{first, second}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := marshalFramed(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			if err = ValidateAggregateResult(frame, tc.plan, selected); (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}
