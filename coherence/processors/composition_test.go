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

func TestProcessorBranches(t *testing.T) {
	first, second := Nop(), Nop()
	base := first.AndThen(second)
	wrapped := base.When(filters.Always())
	encode := func(t *testing.T, p Processor) string {
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	before, guarded := encode(t, base), encode(t, wrapped)
	left := base.AndThen(ConditionalPut(filters.Always(), 99))
	right := base.AndThen(ConditionalPut(filters.Always(), 42))
	if encode(t, base) != before || encode(t, wrapped) != guarded {
		t.Fatal("extending a composite changed an existing processor")
	}
	if encode(t, left) == encode(t, right) || encode(t, left) == before {
		t.Fatal("derived processors should have independent steps")
	}
	for _, branch := range []Processor{base, left, right} {
		want := encode(t, branch)
		for i := 0; i < 8; i++ {
			t.Run("derive", func(t *testing.T) {
				t.Parallel()
				child := branch.AndThen(Nop())
				if encode(t, branch) != want || encode(t, child) == want {
					t.Error("shared chain modified")
				}
			})
		}
	}
}
