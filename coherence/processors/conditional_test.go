/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"encoding/json"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestConditionalPutOperand(t *testing.T) {
	checkOperand(t, int32(0))
	checkOperand(t, int64(0))
	checkOperand(t, false)
	checkOperand(t, "")
	checkOperand(t, []int{})
	checkOperand(t, (*int)(nil))
	checkOperand[any](t, nil)
	checkOperand(t, 7)
}

func checkOperand[V any](t *testing.T, v V) {
	t.Helper()
	expected, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	f := filters.Always()
	for returning, p := range []Processor{ConditionalPut(f, v), ConditionalPutReturning(f, v)} {
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			Value  json.RawMessage
			Return *bool
		}
		if err = json.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		if string(wire.Value) != string(expected) || wire.Return == nil || *wire.Return != (returning == 1) {
			t.Errorf("ConditionalPut[%T] want value %s and return %t, got %s", v, expected, returning == 1, data)
		}
	}
}
