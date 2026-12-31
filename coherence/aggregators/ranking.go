/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"math"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

func (a *topNAggregator[E, R]) valid() bool {
	return a.Results > 0 && a.Results <= math.MaxInt32 && !controls.Missing(*a.Extractor) && extractors.IsValueComparator(a.Comparator)
}
func (a *topNAggregator[E, R]) MarshalJSON() ([]byte, error) {
	if !a.valid() {
		return nil, fmt.Errorf("%w: TopN requires a positive int32 limit, extractor and value comparator", pof.ErrUnsupported)
	}
	type wire topNAggregator[E, R]
	return json.Marshal((*wire)(a))
}

// TupleGroups retains each Java list key as an ordered sequence, including
// null components. Group order is unspecified. JSON numbers in keys are
// json.Number. POF retains the individual boxed numeric types.
type TupleGroups[T any] struct {
	Entries []TupleGroup[T] `json:"entries"`
}

// TupleGroup pairs one composite key with its aggregate result.
type TupleGroup[T any] struct {
	Key   []any `json:"key"`
	Value T     `json:"value"`
}

func (g *TupleGroups[T]) UnmarshalJSON(data []byte) error {
	type wire TupleGroups[T]
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var result wire
	if err := decoder.Decode(&result); err != nil {
		return err
	}
	for _, pair := range result.Entries {
		if len(pair.Key) < 2 {
			return fmt.Errorf("expected a compound group key")
		}
	}
	*g = TupleGroups[T](result)
	return nil
}

type tupleAggregator[T any] struct {
	*abstractAggregator[TupleGroups[T]]
	Extractor  extractors.ValueExtractor[any, any] `json:"extractor"`
	Aggregator Aggregator[T]                       `json:"aggregator"`
	width      int
}

// GroupByMulti groups entries by two or more extractors in the given order.
// It returns a sequence because Java list keys cannot be Go map keys.
func GroupByMulti[T any](agg Aggregator[T], parts ...any) Aggregator[TupleGroups[T]] {
	g := &tupleAggregator[T]{Extractor: extractors.MultiOf(parts...), Aggregator: agg, width: len(parts)}
	g.abstractAggregator = newAbstractAggregator[TupleGroups[T]](groupAggregatorType, g)
	return g
}
func (g *tupleAggregator[T]) POFControl() ctl.Object {
	if g.width < 2 || controls.Missing(g.Aggregator) {
		return ctl.Object{}
	}
	return ctl.New(34, ctl.Nested(g.Extractor), ctl.Nested(g.Aggregator), nil)
}
func (g *tupleAggregator[T]) MarshalJSON() ([]byte, error) {
	if g.width < 2 || controls.Missing(g.Aggregator) {
		return nil, fmt.Errorf("%w: GroupByMulti requires two or more extractors and an aggregator", pof.ErrUnsupported)
	}
	type wire tupleAggregator[T]
	return json.Marshal((*wire)(g))
}
func (g *tupleAggregator[T]) fromPOF(v any) (TupleGroups[T], error) {
	pairs, err := resultAs[pof.ResultMap](v)
	if err != nil {
		return TupleGroups[T]{}, err
	}
	entries := make([]TupleGroup[T], len(pairs))
	for i, pair := range pairs {
		key, ok := pair.Key.([]any)
		if !ok || len(key) != g.width {
			return TupleGroups[T]{}, fmt.Errorf("expected a group key with %d fields", g.width)
		}
		value, err := aggregateValue(g.Aggregator, pair.Value)
		if err != nil {
			return TupleGroups[T]{}, err
		}
		entries[i] = TupleGroup[T]{key, value}
	}
	return TupleGroups[T]{entries}, nil
}
