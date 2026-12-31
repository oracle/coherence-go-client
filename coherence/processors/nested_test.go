/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors_test

import (
	"encoding/json"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

func TestNestedProperties(t *testing.T) {
	codec := pof.NewCodec(nil)
	for _, name := range []string{"a..b", ".n", "n.", "x. .y", "child.set()", "x,y"} {
		for _, op := range []p.Processor{p.Update(name, 0), p.Multiply(name, 1), p.Increment(name, 1)} {
			if _, err := json.Marshal(op); err == nil {
				t.Errorf("JSON accepted %q", name)
			}
			if _, err := codec.MarshalControl(op); err == nil {
				t.Errorf("POF accepted %q", name)
			}
		}
	}
	for _, op := range []p.Processor{p.UpdateLiteral("", 0), p.IncrementLiteral("", 1), p.MultiplyLiteral("", 1)} {
		if _, err := json.Marshal(op); err == nil {
			t.Error("JSON accepted empty literal")
		}
		if _, err := codec.MarshalControl(op); err == nil {
			t.Error("POF accepted empty literal")
		}
	}
	type step struct {
		Name string `json:"name"`
	}
	type path struct {
		Steps []step `json:"extractors"`
	}
	type target struct {
		Read path `json:"extractor"`
		Leaf step `json:"updater"`
	}
	for _, op := range []p.Processor{p.Increment("a.b.c", int32(1)), p.Multiply("a.b.c", int32(0), true)} {
		buf, err := json.Marshal(op)
		if err != nil {
			t.Fatal(err)
		}
		var req struct {
			Manip struct {
				Read  path   `json:"extractor"`
				Write target `json:"updater"`
			} `json:"manipulator"`
		}
		if err = json.Unmarshal(buf, &req); err != nil {
			t.Fatal(err)
		}
		read, write := req.Manip.Read.Steps, req.Manip.Write
		if len(read) != 3 || len(write.Read.Steps) != 2 || read[0].Name != "a" || read[1].Name != "b" || read[2].Name != "c" || read[0] != write.Read.Steps[0] || read[1] != write.Read.Steps[1] || read[2] != write.Leaf {
			t.Fatalf("asymmetric property %s", buf)
		}
		if _, err = codec.MarshalControl(op); err != nil {
			t.Fatal(err)
		}
	}
}
