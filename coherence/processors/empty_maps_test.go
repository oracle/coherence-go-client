/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestEmptyProcessorMaps(t *testing.T) {
	for _, entries := range []map[string]any{nil, {}} {
		for _, p := range []Processor{ConditionalPutAll(filters.Always(), entries), VersionedPutAll(entries, true, true)} {
			for _, op := range []Processor{p, Nop().AndThen(p), p.When(filters.Never()), Priority(0, 0, 0, p)} {
				raw, err := json.Marshal(op)
				if err != nil || !bytes.Contains(raw, []byte(`"entries":{"entries":[]}`)) {
					t.Fatalf("%T with %T encoded as %s: %v", op, p, raw, err)
				}
			}
		}
	}
}
