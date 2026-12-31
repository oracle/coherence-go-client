/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func shapeReply[R any](t *testing.T, m NamedMap[string, int32], rpc *scriptedReduction, agg a.Aggregator[R], json string, wire []byte, valid bool) {
	t.Helper()
	rpc.answer = append([]byte{0x15}, json...)
	if m.getBaseClient().format == "pof" {
		rpc.answer = append([]byte{0x15}, wire...)
	}
	result, err := Aggregate(t.Context(), m, agg)
	if valid && (err != nil || result == nil) {
		t.Fatalf("valid %s rejected: %v", json, err)
	}
	if !valid && (err == nil || result != nil) {
		t.Fatalf("accepted %s: %v %v", json, result, err)
	}
}

func TestAggregateShapes(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format))
			if format == "pof" {
				s.pofCodec = pof.NewCodec(nil)
			}
			m, err := GetNamedMap[string, int32](s, "shapes")
			if err != nil {
				t.Fatal(err)
			}
			rpc := &scriptedReduction{}
			m.getBaseClient().client = rpc
			id := e.Identity[int32]()
			pair := a.Composite(a.Count(), a.Min(id))
			wrapped := a.Priority(0, 0, 0, pair)
			top := a.TopValues(id, 1)
			groups := a.GroupBy(id, wrapped)
			tuple := a.GroupByMulti(a.Count(), id, id)
			reduce := a.Reduce[string](id)
			// POF collection (55), Object[] (57), map (5b), null (64), compact 1 (6a).
			shapeReply(t, m, rpc, pair, "[1]", []byte{0x55, 1, 0x6a}, false)
			shapeReply(t, m, rpc, wrapped, "[1,1,1]", []byte{0x55, 3, 0x6a, 0x6a, 0x6a}, false)
			shapeReply(t, m, rpc, groups, `{"entries":[{"key":1,"value":[1]}]}`, []byte{0x5b, 1, 0x6a, 0x55, 1, 0x6a}, false)
			shapeReply(t, m, rpc, tuple, `{"entries":[{"key":[1,1,1],"value":1}]}`, []byte{0x5b, 1, 0x55, 3, 0x6a, 0x6a, 0x6a, 0x6a}, false)
			shapeReply(t, m, rpc, a.Composite(tuple), `[{"entries":[{"key":[1,1,1],"value":1}]}]`, []byte{0x55, 1, 0x5b, 1, 0x55, 3, 0x6a, 0x6a, 0x6a, 0x6a}, false)
			shapeReply(t, m, rpc, top, "[1,1]", []byte{0x57, 2, 0x6a, 0x6a}, false)
			shapeReply(t, m, rpc, a.Composite(top), "[[1,1]]", []byte{0x55, 1, 0x57, 2, 0x6a, 0x6a}, false)
			if format == "json" {
				shapeReply(t, m, rpc, a.Distinct(e.Identity[byte]()), `"AQI="`, nil, false)
				shapeReply(t, m, rpc, a.Distinct(e.Identity[byte]()), "[1,2]", nil, true)
			}
			shapeReply(t, m, rpc, top, "null", []byte{0x64}, false)
			shapeReply(t, m, rpc, reduce, "null", []byte{0x64}, false)
			shapeReply(t, m, rpc, reduce, "{}", []byte{0x55, 0}, false)
			shapeReply(t, m, rpc, reduce, `{"entries":null}`, []byte{0x57, 0}, false)
			shapeReply(t, m, rpc, a.GroupBy(e.Identity[any](), a.Count()), `{"entries":[null]}`, []byte{0x64}, false)
			shapeReply(t, m, rpc, a.GroupBy(e.Identity[any](), a.Count()), `{"entries":[{"value":1}]}`, []byte{0x5b, 1, 0x64, 0x6a}, true)
			shapeReply(t, m, rpc, reduce, `{"entries":[]}`, []byte{0x5b, 0}, true)
			shapeReply(t, m, rpc, groups, `{"entries":[]}`, []byte{0x5b, 0}, true)
			shapeReply(t, m, rpc, tuple, `{"entries":[{"key":[1,null],"value":1}]}`, []byte{0x5b, 1, 0x55, 2, 0x6a, 0x64, 0x6a}, true)
			shapeReply(t, m, rpc, a.Composite(top), "[[1]]", []byte{0x55, 1, 0x57, 1, 0x6a}, true)
			shapeReply(t, m, rpc, wrapped, "[0,null]", []byte{0x55, 2, 0x69, 0x64}, true)
		})
	}
}
