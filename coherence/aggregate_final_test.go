/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

type finalAggregate[R any] struct {
	frame []byte
	calls int
}

func (c *finalAggregate[R]) AndThen(a.Aggregator[R]) a.Aggregator[R] { return c }
func (c *finalAggregate[R]) MarshalJSON() ([]byte, error)            { c.calls++; return c.frame, nil }
func finalControl[R any](t *testing.T, value any) *finalAggregate[R] {
	t.Helper()
	frame, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return &finalAggregate[R]{frame: frame}
}

func TestFinalAggregateContract(t *testing.T) {
	id := e.Identity[int32]()
	project := a.Reduce[string](id)
	cases := []struct {
		name    string
		control any
		reply   string
		valid   bool
	}{
		{"pair", a.Composite(a.Count(), a.Min(id)), `[1,7]`, true},
		{"pair count", a.Composite(a.Count(), a.Min(id)), `[1]`, false},
		{"empty pair", a.Composite(a.Count(), a.Min(id)), `[0,null]`, true},
		{"priority count", a.Priority(0, 0, 0, a.Composite(a.Count(), a.Min(id))), `[1]`, false},
		{"projection", project, `{"entries":[{"key":"alpha","value":7}]}`, true},
		{"nullable projection", project, `{"entries":[{"key":"alpha"}]}`, true},
		{"empty projection", project, `{"@class":"util.LiteMap","entries":[]}`, true},
		{"unrequested row", project, `{"entries":[{"key":"outside","value":7}]}`, false},
		{"repeated row", project, `{"entries":[{"key":"alpha","value":7},{"key":"\u0061lpha","value":7}]}`, false},
		{"missing entries", project, `{"@class":"example.Opaque"}`, false},
		{"group scope", a.GroupBy(id, project), `{"entries":[{"key":7,"value":{"entries":[{"key":"alpha","value":7}]}},{"key":31,"value":{"entries":[{"key":"alpha","value":7}]}}]}`, false},
		{"independent reducers", a.Composite(project, project), `[{"entries":[{"key":"alpha","value":7}]},{"entries":[{"key":"alpha","value":7}]}]`, true},
		{"nullable group", a.GroupBy(e.Identity[any](), a.Count()), `{"entries":[{"value":1}]}`, true},
		{"opaque leaf", map[string]any{"@class": "example.Aggregate"}, `{"value":null}`, true},
	}
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, int32](s, "final-aggregate")
			if err != nil {
				t.Fatal(err)
			}
			fake := &scriptedReduction{}
			if protocol == "v0" {
				m.getBaseClient().client = fake
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					agg := finalControl[any](t, tc.control)
					fake.answer = append([]byte{0x15}, tc.reply...)
					var result *any
					done := runListenerOp(func() error {
						var err error
						result, err = AggregateKeys(t.Context(), m, []string{"alpha", "missing"}, agg)
						return err
					})
					if protocol == "v1" {
						call := receiveListener(t, calls)
						if err := call.row(nil, fake.answer); err != nil {
							t.Fatal(err)
						}
						call.send(t, "ack")
					}
					err := receiveListener(t, done)
					if (err == nil) != tc.valid || (!tc.valid && result != nil) || (tc.valid && result == nil) {
						t.Fatalf("valid=%v result=%v err=%v", tc.valid, result, err)
					}
					if agg.calls != 1 {
						t.Fatalf("control encoded %d times", agg.calls)
					}
				})
			}
			if protocol == "v1" {
				checkNoPendingRequests(t, s)
			}
		})
	}
}

type aggregateArray [2]int

func (a *aggregateArray) UnmarshalJSON(data []byte) error {
	if !bytes.Equal(data, []byte(`[1,7]`)) {
		panic("unexpected application decoder admission")
	}
	type plain aggregateArray
	return json.Unmarshal(data, (*plain)(a))
}
func TestAggregateBeforeApplicationDecoder(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, int32](s, "aggregate-decoder")
	if err != nil {
		t.Fatal(err)
	}
	rpc := &scriptedReduction{}
	m.getBaseClient().client = rpc
	control := a.Composite(a.Count(), a.Min(e.Identity[int32]()))
	for _, data := range []string{`[1]`, `[1,7,9]`, `[1,7]`} {
		rpc.answer = []byte("\x15" + data)
		result, err := Aggregate(t.Context(), m, finalControl[aggregateArray](t, control))
		if (err == nil) != (data == `[1,7]`) || (err != nil && result != nil) {
			t.Fatalf("%s: %v %v", data, result, err)
		}
	}
}
