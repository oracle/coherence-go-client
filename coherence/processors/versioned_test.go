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

type versionJSON struct {
	calls int
	raw   string
}

func (v *versionJSON) MarshalJSON() ([]byte, error) {
	v.calls++
	return []byte(v.raw), nil
}

func TestVersionedValues(t *testing.T) {
	for _, v := range []any{nil, (*versionJSON)(nil), json.RawMessage("null"), &versionJSON{raw: " null "}} {
		for _, p := range []Processor{VersionedPut(v, true, false), VersionedPutAll(map[string]any{"valid": struct{}{}, "bad": v}, false, true)} {
			for _, op := range []Processor{p, ConditionalPut(filters.Always(), 42).AndThen(p), Priority(0, 0, 0, p.When(filters.Never()))} {
				if raw, err := json.Marshal(op); err == nil {
					t.Fatalf("accepted %T in %T: %s", v, p, raw)
				}
			}
		}
	}
	for _, bulk := range []bool{false, true} {
		v := versionJSON{raw: `{"version":2}`}
		var p Processor
		if bulk {
			p = VersionedPutAll(map[string]*versionJSON{"k": &v}, false, true)
		} else {
			p = VersionedPut(&v, false, true)
		}
		raw, err := json.Marshal(p)
		if err != nil || v.calls != 1 || !bytes.Contains(raw, []byte(`"value":{"version":2}`)) || !bytes.Contains(raw, []byte(`"insert":false,"return":true`)) {
			t.Fatalf("bulk=%t calls=%d raw=%s err=%v", bulk, v.calls, raw, err)
		}
	}
}
