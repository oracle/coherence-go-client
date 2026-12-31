/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestBeanPaths(t *testing.T) {
	for _, name := range []string{"Score", "Child.Score", "Child.Child.Score", "", " ", ".Score", "Child.", "Child..Score", "Child. .Score", "Child.getScore()", "A,B", "Child.Score ", " Child.Score"} {
		good := name == "Score" || name == "Child.Score" || name == "Child.Child.Score"
		for _, useIs := range []bool{false, true} {
			m := PropertyManipulator{Name: name, UseIsPrefix: useIs}
			for _, op := range []Processor{IncrementWith(m, int32(1)), MultiplyWith(m, int32(2), true)} {
				raw, jerr := json.Marshal(op)
				_, perr := pof.NewCodec(nil).MarshalControl(op)
				if good != (jerr == nil) || good != (perr == nil) {
					t.Errorf("bean path %q: JSON %v POF %v", name, jerr, perr)
				}
				if good && !strings.Contains(string(raw), `"name":"`+name+`"`) {
					t.Errorf("lost path: %s", raw)
				}
			}
		}
	}
}
