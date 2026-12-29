/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestAssociationScope(t *testing.T) {
	base := filters.Always()
	assoc := base.AssociatedWith(0)
	keys := filters.InKeySet(base, "k")
	for _, f := range []filters.Filter{
		filters.Not(assoc), filters.All(base, assoc), filters.InKeySet(assoc, "k"),
		assoc.AssociatedWith("anchor"), keys.AssociatedWith("anchor"),
		filters.NewEventFilterFromFilter(base).AssociatedWith("anchor"),
		base.AssociatedWith(nil), base.AssociatedWith([]int{1}), base.AssociatedWith(base),
	} {
		if _, err := filters.QueryScope(f); err == nil {
			t.Fatalf("invalid associated query accepted: %T", f)
		}
	}
	if ok, err := filters.QueryScope(assoc); err != nil || !ok {
		t.Fatalf("zero anchor: %v %v", ok, err)
	}
	for _, format := range []string{"json", "pof"} {
		s := &Session{sessOpts: &SessionOptions{Format: format}, genericSerializer: NewSerializer[any](format), pofCodec: pof.NewCodec(nil)}
		if _, err := s.encodeControl(assoc); err != nil {
			t.Fatal(err)
		}
		for _, control := range []any{
			assoc, filters.NewEventFilterFromFilter(assoc),
			processors.Touch().When(assoc), processors.ConditionalRemove(assoc),
			processors.ConditionalPut(assoc, int32(1)),
			processors.ConditionalPutAll(assoc, map[string]int32{"k": 1}),
			aggregators.GroupByWhen(extractors.Identity[string](), aggregators.Count(), assoc),
		} {
			if _, err := s.serializeControl(control); err == nil {
				t.Fatalf("%s accepted query-only filter in %T", format, control)
			}
		}
	}
}
