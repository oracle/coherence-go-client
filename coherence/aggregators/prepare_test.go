/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"encoding/json"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func preparedTest[R any](t *testing.T, format string, a Aggregator[R], allowed map[string]struct{}) *PreparedResult[R] {
	t.Helper()
	frame, err := json.Marshal(a)
	frame = append([]byte{0x15}, frame...)
	if format == "pof" {
		frame, err = pof.NewCodec(nil).MarshalControl(a)
	}
	if err != nil {
		t.Fatal(err)
	}
	p, err := PrepareResult(a, format, frame, allowed)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPreparedAggregateLifetime(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			pair := Composite(Count(), Min(extractors.Identity[int32]())).(*orderedComposite)
			p := preparedTest(t, format, pair, nil)
			pair.Aggregators = pair.Aggregators[:1]
			var got *[]any
			var err error
			if format == "json" {
				got, err = p.DecodeJSON([]byte("\x15[1,7]"))
			} else {
				got, err = p.DecodePOF(pof.NewCodec(nil), []byte{0x15, 0x55, 2, 0x6a, 0x70})
			}
			if err != nil || got == nil || len(*got) != 2 {
				t.Fatalf("snapshot: %v %v", got, err)
			}
			if format == "json" {
				got, err = p.DecodeJSON([]byte("\x15[1]"))
			} else {
				got, err = p.DecodePOF(pof.NewCodec(nil), []byte{0x15, 0x55, 1, 0x6a})
			}
			if err == nil || got != nil {
				t.Fatal("result contract changed with caller")
			}
		})
	}
}

func TestPreparedAggregateSelectedSnapshot(t *testing.T) {
	allowed := map[string]struct{}{`"a"`: {}}
	p := preparedTest(t, "json", Reduce[string](extractors.Identity[int32]()), allowed)
	delete(allowed, `"a"`)
	allowed[`"b"`] = struct{}{}
	for i := 0; i < 2; i++ {
		v, err := p.DecodeJSON([]byte("\x15" + `{"entries":[{"key":"a","value":7}]}`))
		if err != nil || v == nil || len(v.Entries) != 1 || v.Entries[0].Key != "a" {
			t.Fatalf("%v %v", v, err)
		}
	}
}

func TestFinalRecorderMustBeStandalone(t *testing.T) {
	for _, name := range []string{"aggregator.PriorityAggregator", "util.aggregator.PriorityAggregator"} {
		data := []byte("\x15" + `{"@class":"` + name + `","aggregator":{"@class":"aggregator.QueryRecorder","type":{"enum":"TRACE"}}}`)
		if _, err := PrepareResult(Record(), "json", data, nil); err == nil {
			t.Fatal("accepted wrapped record")
		}
	}
	for _, format := range []string{"json", "pof"} {
		preparedTest(t, format, Record(), nil)
	}
}

func TestAggregatePOFValidationBeforeBindings(t *testing.T) {
	type row struct{ N int32 }
	reads := 0
	var registry pof.Registry
	if err := pof.Register(&registry, 12000, 0, func(w *pof.Writer, v row) { w.WriteObject(0, v.N) }, func(r *pof.Reader) row { reads++; return row{pof.Read[int32](r, 0)} }); err != nil {
		t.Fatal(err)
	}
	codec := pof.NewCodec(&registry)
	request := Composite(Count(), Composite(Count(), Count()))
	p := preparedTest(t, "pof", request, nil)
	frame, err := pof.NewSerializer[any](codec).Serialize([]any{row{7}, []any{int32(1)}})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := p.DecodePOF(codec, frame); err == nil || v != nil || reads != 0 {
		t.Fatalf("%v %v reads=%d", v, err, reads)
	}
}

type preparedAlias[R any] struct{ wire any }

func (a preparedAlias[R]) AndThen(Aggregator[R]) Aggregator[R] { return a }
func (a preparedAlias[R]) MarshalJSON() ([]byte, error)        { return json.Marshal(a.wire) }

type reducerArray [2]AggregationResult[string, int32]
type reducerSlice []AggregationResult[string, int32]
type changedReducerArray reducerArray

func (a *changedReducerArray) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, (*reducerArray)(a)); err != nil {
		return err
	}
	a[0].Entries[0].Key = "changed"
	return nil
}

func TestPreparedTypedReducerComposite(t *testing.T) {
	control := Composite(Reduce[string](extractors.Identity[int32]()), Reduce[string](extractors.Identity[int32]()))
	frame := []byte("\x15" + `[{"entries":[{"key":"a","value":7}]},{"entries":[{"key":"a","value":7}]}]`)
	allowed := map[string]struct{}{`"a"`: {}}
	array := preparedTest(t, "json", preparedAlias[reducerArray]{control}, allowed)
	if v, err := array.DecodeJSON(frame); err != nil || v == nil || v[1].Entries[0].Value != 7 {
		t.Fatalf("array: %v %v", v, err)
	}
	slice := preparedTest(t, "json", preparedAlias[reducerSlice]{control}, allowed)
	if v, err := slice.DecodeJSON(frame); err != nil || v == nil || len(*v) != 2 {
		t.Fatalf("slice: %v %v", v, err)
	}
	changed := preparedTest(t, "json", preparedAlias[changedReducerArray]{control}, allowed)
	if v, err := changed.DecodeJSON(frame); err == nil || v != nil {
		t.Fatalf("changed key: %v %v", v, err)
	}
}

type preparedRecord struct{ Called bool }

func (r *preparedRecord) UnmarshalJSON(data []byte) error {
	var raw struct {
		Type    struct{ Enum string }
		Results []any
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Type.Enum != Explain || raw.Results == nil {
		panic("invalid record reached application decoder")
	}
	r.Called = true
	return nil
}

func TestPreparedCustomRecord(t *testing.T) {
	plan := preparedTest(t, "json", preparedAlias[preparedRecord]{Record()}, nil)
	for _, tc := range []struct {
		wire  string
		valid bool
	}{
		{`{"type":{"enum":"EXPLAIN"},"results":[]}`, true},
		{`{"type":{"enum":"TRACE"},"results":[]}`, false},
		{`{"type":{"enum":"EXPLAIN"}}`, false},
	} {
		v, err := plan.DecodeJSON([]byte("\x15" + tc.wire))
		if (err == nil) != tc.valid || (tc.valid && (v == nil || !v.Called)) || (!tc.valid && v != nil) {
			t.Fatalf("%v %v", v, err)
		}
	}
}
