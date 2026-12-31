/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	"strings"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

type encodedGuard struct {
	f.Filter
	data  string
	calls *int
}

func (g encodedGuard) MarshalJSON() ([]byte, error) {
	if g.calls != nil {
		*g.calls++
	}
	return []byte(g.data), nil
}

type encodedStep struct{ p.Processor }

func (encodedStep) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

type encodedProperty struct{ e.ValueExtractor[any, int32] }

func (encodedProperty) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

func TestFinalJSONControls(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	guard := encodedGuard{data: "null"}
	step := encodedStep{p.Nop()}
	event := encodedGuard{data: `{"@class":"util.filter.MapEventFilter","mask":1,"filter":{"@class":"util.filter.AlwaysFilter"}}`}

	property := encodedProperty{e.Identity[int32]()}
	for _, op := range []any{
		event, f.Not(event), p.ConditionalPut(event, 1), f.NewEventFilterFromFilter(guard), f.NewEventFilterFromFilter(event),
		a.GroupByWhen(e.Identity[int32](), a.Count(), guard),
		guard, step, p.ConditionalPut(guard, 1), p.ConditionalRemove(guard), p.Priority(0, 0, 0, p.Nop().When(guard)),
		p.ConditionalPut(f.Always(), 42).AndThen(step), p.Conditional(f.Always(), step), f.Equal[int32](property, 1),
		f.Not(guard), f.All(f.Never(), guard), a.Composite(a.Count(), a.Min[int32](property)), f.Priority(0, 0, 0, guard),
		encodedGuard{data: `{"@class":"filter.NotFilter"}`}, encodedGuard{data: `{"@class":"filter.NotFilter","filter":{"@class":"processor.ConditionalRemove"}}`},
		encodedGuard{data: `{"@class":"util.filter.AndFilter","filters":[]}`},
		encodedGuard{data: strings.Repeat(`{"@class":"filter.NotFilter","filter":`, 65) + `{"@class":"filter.AlwaysFilter"}` + strings.Repeat("}", 65)},
	} {
		if b, err := s.serializeControl(op); err == nil {
			t.Errorf("sent %T as %s", op, b)
		}
	}
	calls := 0
	custom := encodedGuard{calls: &calls, data: `{"@class":"example.Custom","filter":null}`}
	for _, op := range []any{p.ConditionalPut(custom, false), p.ConditionalPut[any](f.Always(), nil),
		p.ConditionalPut(f.Always(), json.RawMessage(`{"@class":"processor.ConditionalPut","filter":null}`)),
		p.ConditionalPut(f.Always(), 0), f.All(), f.Any(), a.GroupBy(e.Identity[int32](), a.Count()), a.Composite(a.Count(), a.Min(e.Identity[int32]())), e.Safe[int32](true)} {
		if _, err := s.serializeControl(op); err != nil {
			t.Errorf("%T: %v", op, err)
		}
	}
	for _, eventRoot := range []any{f.NewEventFilterFromMask(f.MaskAll), f.CacheEvent(f.MaskAll, nil, f.Natural), f.ValueChange(e.Identity[int32]()), newProjectionFilter(f.Always(), e.Identity[int32]())} {
		if _, err := s.encodeControl(eventRoot); err != nil {
			t.Errorf("listener %T: %v", eventRoot, err)
		}
	}
	if calls != 1 {
		t.Fatalf("guard serialized %d times", calls)
	}
}
func TestJSONControlStopsDispatch(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, int32](s, "guard")
	if err != nil {
		t.Fatal(err)
	}
	trap := &aggregateTrap{}
	m.getBaseClient().client = trap
	_, err = AggregateFilter(t.Context(), m, encodedGuard{data: "null"}, a.Count())
	if err == nil || trap.calls != 0 {
		t.Fatalf("err %v, calls %d", err, trap.calls)
	}
}
