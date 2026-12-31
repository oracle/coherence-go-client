/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

func TestEventPredicateScope(t *testing.T) {
	ev := f.NewEventFilterFromMask(f.MaskAll)
	id := e.Identity[int32]()
	for _, format := range []string{"json", "pof"} {
		s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format))
		if format == "pof" {
			s.pofCodec = pof.NewCodec(nil)
		}
		m, err := GetNamedMap[string, int32](s, "events")
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []f.Filter{ev, *ev, f.Not(ev), f.All(f.Never(), ev), f.Or(ev, f.Always()), f.NewEventFilterFromFilter(ev), f.ValueChange(id), f.CacheEvent(f.MaskAll, nil, f.Natural), f.SemiLite(f.MaskAll, nil)} {
			if _, err := NewEntryPager(m, bad, 3); err == nil {
				t.Errorf("%s accepted pager %T", format, bad)
			}
			if _, err := f.QueryScope(bad); err == nil {
				t.Errorf("accepted query %T", bad)
			}
			if !f.IsEventSelector(bad) && !f.IsQueryOnly(bad) {
				t.Errorf("accepted nested event %T", bad)
			}
			for _, op := range []any{bad, p.ConditionalPut(bad, 1), p.ConditionalRemove(bad), p.Nop().When(bad), p.ConditionalPutAll(bad, map[string]int{"a": 1}), a.GroupByWhen(id, a.Count(), bad)} {
				if _, err := s.serializeControl(op); err == nil {
					t.Errorf("%s accepted %T in %T", format, bad, op)
				}
			}
		}
		for _, ok := range []f.Filter{ev, *ev, f.NewEventFilter(f.MaskAll, f.Not(f.Never()))} {
			if !f.IsEventSelector(ok) || f.IsQueryOnly(ok) {
				t.Fatalf("lost listener %T", ok)
			}
			if _, err := s.encodeControl(ok); err != nil {
				t.Fatal(err)
			}
		}
	}
}
