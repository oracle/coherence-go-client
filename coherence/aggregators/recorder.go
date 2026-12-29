/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

// Record builds a typed query recorder for JSON and POF sessions. The
// default is Explain. Pass Trace for actual execution counts and timings.
// Use as a standalone aggregator with Aggregate or AggregateFilter.
func Record(mode ...string) Aggregator[pof.QueryRecord] {
	kind := Explain
	if len(mode) == 1 {
		kind = mode[0]
	} else if len(mode) > 1 {
		kind = ""
	}
	return recorder[pof.QueryRecord](kind)
}

func recorder[R any](kind string) Aggregator[R] {
	q := &queryRecorderAggregator[R]{ExplainType: EnumType{kind}}
	q.abstractAggregator = newAbstractAggregator[R](queryAggregatorType, q)
	return q
}

// IsQueryRecorder reports whether the aggregator requests a query plan.
func IsQueryRecorder[R any](a Aggregator[R]) bool {
	_, ok := a.(*queryRecorderAggregator[R])
	return ok
}

func (a *queryRecorderAggregator[R]) POFControl() ctl.Object {
	switch a.ExplainType.Enum {
	case Explain:
		return ctl.New(251, int32(0))
	case Trace:
		return ctl.New(251, int32(1))
	default:
		return ctl.Object{}
	}
}

func (a *queryRecorderAggregator[R]) decodeRecord(data []byte) (*R, error) {
	record, err := pof.DecodeQueryRecord(data)
	if err != nil {
		return nil, err
	}
	if record.Type.Enum != a.ExplainType.Enum {
		return nil, fmt.Errorf("POF query record: expected %s, got %s", a.ExplainType.Enum, record.Type.Enum)
	}
	if result, ok := any(record).(*R); ok {
		return result, nil
	}
	// QueryRecorder predates the typed API. Build its map directly to
	// avoid passing 64-bit partition words or durations through float64.
	results := make([]any, len(record.Results))
	for i, part := range record.Results {
		bits := make([]any, len(part.PartitionSet.Bits))
		for j, word := range part.PartitionSet.Bits {
			bits[j] = word
		}
		results[i] = map[string]any{
			"partitionSet": map[string]any{"partitionCount": part.PartitionSet.PartitionCount, "bits": bits},
			"steps":        stepMaps(part.Steps),
		}
	}
	m := map[string]any{"type": map[string]any{"enum": record.Type.Enum}, "results": results}
	result, err := resultAs[R](m)
	return &result, err
}

func stepMaps(steps []pof.QueryStep) []any {
	out := make([]any, len(steps))
	for i, s := range steps {
		records := make([]any, len(s.IndexLookupRecords))
		for j, lookup := range s.IndexLookupRecords {
			item := map[string]any{"extractor": lookup.Extractor, "ordered": lookup.Ordered}
			if lookup.Index != nil {
				item["index"] = *lookup.Index
			}
			records[j] = item
		}
		out[i] = map[string]any{
			"filter": s.Filter, "efficiency": s.Efficiency, "millis": s.DurationMillis,
			"keySetSizePre": s.KeySetSizePre, "keySetSizePost": s.KeySetSizePost,
			"indexLookupRecords": records, "subSteps": stepMaps(s.SubSteps),
		}
	}
	return out
}
