/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestExtendControls(t *testing.T) {
	id := extractors.Identity[int32]()
	gt := filters.Greater(id, int32(10))
	proc := processors.ExtractWith(id)
	controls := map[string]any{
		"change":              filters.ValueChange(id),
		"length":              filters.ValueChange(extractors.Extract[int32]("length()")),
		"natural":             filters.CacheEvent(filters.MaskAll, nil, filters.Natural),
		"synthetic":           filters.CacheEvent(filters.MaskDeleted, gt, filters.Synthetic),
		"semi":                filters.SemiLite(filters.MaskAll, nil),
		"conditional-false":   newConditionalIndex(gt, id, false),
		"conditional-true":    newConditionalIndex(gt, id, true),
		"filter":              filters.Priority(0, 0, 0, gt),
		"processor":           processors.Priority(0, 0, 0, proc),
		"scheduled-filter":    filters.Priority(-1, 2000, 1, gt),
		"scheduled-processor": processors.Priority(-1, 2000, 1, proc),
	}
	raw, err := os.ReadFile("testdata/extend.hex")
	if err != nil {
		t.Fatal(err)
	}
	c := pof.NewCodec(nil)
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		name, want, _ := strings.Cut(line, " ")
		control := controls[name]
		got, err := c.MarshalControl(control)
		if err != nil || hex.EncodeToString(got) != want {
			t.Errorf("%s = %x %v, want %s", name, got, err, want)
		}
		encoded, err := json.Marshal(control)
		if name == "semi" {
			if err == nil {
				t.Error("semi-lite accepted by JSON")
			}
		} else if err != nil || !strings.HasPrefix(string(encoded), `{"@class":"util.`) {
			t.Errorf("%s: %s %v", name, encoded, err)
		}
		delete(controls, name)
	}
	if len(controls) != 0 {
		t.Fatal("missing Java examples", controls)
	}
	for _, invalid := range []any{
		filters.CacheEvent(0, gt, filters.Natural),
		filters.CacheEvent(filters.MaskAll, gt, 0),
		filters.CacheEvent(filters.MaskAll, gt.AssociatedWith("k"), filters.Synthetic),
		filters.SemiLite(filters.MaskAll, filters.InKeySet(gt, "k")),
		filters.ValueChange(extractors.Key[int32](id)),
		filters.Priority(-2, 0, 1, gt), filters.Priority(0, -2, 1, gt), filters.Priority(0, 0, 3, gt),
		filters.Priority(0, 0, 0, filters.ValueChange(id)), filters.Priority(0, 0, 0, nil),
		processors.Priority(0, 0, -1, proc), processors.Priority(0, 0, 2, nil),
	} {
		if _, err := c.MarshalControl(invalid); err == nil {
			t.Errorf("POF accepted %T", invalid)
		}
		if _, err := json.Marshal(invalid); err == nil {
			t.Errorf("JSON accepted %T", invalid)
		}
	}
	for _, e := range []filters.Filter{filters.SemiLite(filters.MaskAll, gt), filters.CacheEvent(filters.MaskAll, gt, filters.Synthetic), filters.ValueChange(id)} {
		for _, q := range []filters.Filter{e, gt.Or(e), e.AssociatedWith("k")} {
			if _, err := filters.QueryScope(q); err == nil || filters.IsViewPredicate(q) {
				t.Errorf("event selector in query %T", q)
			}
		}
	}
}

func TestExtendControlBoundaries(t *testing.T) {
	id := extractors.Identity[int32]()
	gt := filters.Greater(id, 10)
	change := filters.ValueChange(id)
	priority := filters.Priority(-1, 2000, 1, gt)
	proc := processors.Priority(-1, 2000, 1, processors.ExtractWith(id))
	for _, control := range []any{priority, proc} {
		b, err := json.Marshal(control)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(b, &fields); err != nil || string(fields["executionTimeout"]) != "-1" || string(fields["requestTimeout"]) != "2000" || string(fields["schedulingPriority"]) != "1" {
			t.Fatalf("priority metadata: %s (%v)", b, err)
		}
	}
	if filters.IsViewPredicate(priority) {
		t.Fatal("scheduling wrapper entered a resident view")
	}
	for _, f := range []filters.Filter{nil, change, gt.AssociatedWith("k")} {
		if err := AddConditionalIndex[string, int32, int32](t.Context(), nil, f, id, true, false); err == nil {
			t.Fatal("invalid index accepted")
		}
	}
	for _, control := range []any{processors.Touch().When(change), processors.Touch().When(gt.And(change))} {
		if _, err := json.Marshal(control); err == nil {
			t.Fatal("accepted event condition in JSON")
		}
		if _, err := pof.NewCodec(nil).MarshalControl(control); err == nil {
			t.Fatal("accepted event condition in POF")
		}
	}
}
