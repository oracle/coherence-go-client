/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"encoding/json"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
)

// ValidateRecorder limits EXPLAIN and TRACE to standalone unkeyed
// aggregations. A view key restriction is also an explicit key selection.
func ValidateRecorder(a any, selected bool) error {
	if r, ok := a.(interface{ recorderMode() string }); ok {
		if selected {
			return fmt.Errorf("%w: QueryRecorder does not support explicit keys", pof.ErrUnsupported)
		}
		mode := r.recorderMode()
		if mode != Explain && mode != Trace {
			return fmt.Errorf("%w: invalid query recorder mode %q", pof.ErrUnsupported, mode)
		}
	} else if hasRecorder(a) {
		return fmt.Errorf("%w: QueryRecorder must be standalone", pof.ErrUnsupported)
	}
	return nil
}

func (q *queryRecorderAggregator[R]) recorderMode() string {
	if q == nil {
		return ""
	}
	return q.ExplainType.Enum
}
func (q *queryRecorderAggregator[R]) MarshalJSON() ([]byte, error) {
	if err := ValidateRecorder(q, false); err != nil {
		return nil, err
	}
	type wire queryRecorderAggregator[R]
	return json.Marshal((*wire)(q))
}

func hasRecorder(a any) bool {
	r, ok := a.(interface{ hasRecorder() bool })
	return ok && !controls.Missing(a) && r.hasRecorder()
}
func (*queryRecorderAggregator[R]) hasRecorder() bool    { return true }
func (p *priorityAggregator[R]) hasRecorder() bool       { return hasRecorder(p.Aggregator) }
func (g *groupByAggregatorImpl[G, T]) hasRecorder() bool { return hasRecorder(g.Agg) }
func (g *tupleAggregator[T]) hasRecorder() bool          { return hasRecorder(g.Aggregator) }
func (c *orderedComposite) hasRecorder() bool {
	for _, child := range c.Aggregators {
		if hasRecorder(child) {
			return true
		}
	}
	return false
}

// DecodeJSONRecord validates the returned mode against the request. The
// legacy map keeps Java metadata and receives the exact signed mask words.
func DecodeJSONRecord[R any](a Aggregator[R], data []byte) (*R, error) {
	q, ok := a.(*queryRecorderAggregator[R])
	if !ok {
		return nil, fmt.Errorf("expected a query recorder")
	}
	plan, err := pof.DecodeJSONQueryRecord(data)
	if err != nil {
		return nil, err
	}
	if plan.Type.Enum != q.recorderMode() {
		return nil, fmt.Errorf("JSON query record: expected %s, got %s", q.recorderMode(), plan.Type.Enum)
	}
	if typed, ok := any(plan).(*R); ok {
		return typed, nil
	}
	var legacy map[string]any
	if err = json.Unmarshal(data, &legacy); err != nil {
		return nil, err
	}
	rows, ok := legacy["results"].([]any)
	if !ok || len(rows) != len(plan.Results) {
		return nil, fmt.Errorf("invalid query partials")
	}
	for i, part := range plan.Results {
		row, _ := rows[i].(map[string]any)
		mask, _ := row["partitionSet"].(map[string]any)
		words, _ := mask["bits"].([]any)
		if mask == nil || len(words) != len(part.PartitionSet.Bits) {
			return nil, fmt.Errorf("invalid query partition mask")
		}
		for j, word := range part.PartitionSet.Bits {
			words[j] = word
		}
	}
	result, err := resultAs[R](legacy)
	return &result, err
}
