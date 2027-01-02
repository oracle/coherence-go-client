/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"encoding/json"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/internal/controls"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Explicit Java primitive aggregators preserve their native arithmetic. JSON
// requires the server aliases added by Coherence #264; no decimal substitute
// or automatic format fallback is used.
type primitiveAggregator[E processors.Number, R any] struct {
	*abstractAggregatorWithExtractor[E, R]
	id int32
}

func primitive[R any, E processors.Number](name string, id int32, e extractors.ValueExtractor[any, E]) Aggregator[R] {
	a := &primitiveAggregator[E, R]{id: id}
	a.abstractAggregatorWithExtractor = newAbstractAggregatorWithExtractor("aggregator."+name, e, a)
	return a
}

func (a *primitiveAggregator[E, R]) POFControl() ctl.Object {
	return numeric[E](a.id, *a.Extractor)
}

func (a *primitiveAggregator[E, R]) MarshalJSON() ([]byte, error) {
	if a == nil || a.Extractor == nil || controls.Missing(*a.Extractor) || numeric[E](a.id, *a.Extractor).ID == 0 {
		return nil, fmt.Errorf("%w: primitive aggregation requires a supported numeric extractor", pof.ErrUnsupported)
	}
	return json.Marshal(struct {
		Type      string                            `json:"@class"`
		Extractor extractors.ValueExtractor[any, E] `json:"extractor"`
		Parallel  bool                              `json:"parallel"`
	}{a.Type, *a.Extractor, false})
}

const longSumID = 38

func (a *primitiveAggregator[E, R]) continuousExtend() bool { return a.id == longSumID }

// LongSum sums non-null numbers using Java longValue and signed 64-bit
// arithmetic. Integer inputs retain all 64 bits. Floating inputs lose their
// fractional part. Sum overflow wraps. An empty selection returns nil.
// JSON requires the aliases added by Coherence #264.
func LongSum[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongSum", longSumID, e)
}

// LongMin returns the minimum Java longValue, or nil if no non-null
// numbers were extracted. JSON requires the aliases added by Coherence #264.
func LongMin[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongMin", 37, e)
}

// LongMax returns the maximum Java longValue, or nil if no non-null
// numbers were extracted. JSON requires the aliases added by Coherence #264.
func LongMax[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongMax", 36, e)
}

// DoubleSum sums non-null numbers in Java double precision, or returns nil
// for an empty selection. JSON requires the aliases added by Coherence #264.
func DoubleSum[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleSum", 33, e)
}

// DoubleAverage averages non-null numbers in Java double precision, or
// returns nil for an empty selection. JSON requires the aliases added by Coherence #264.
func DoubleAverage[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleAverage", 30, e)
}

// DoubleMin returns the minimum Java doubleValue, or nil if no non-null
// numbers were extracted. JSON requires the aliases added by Coherence #264.
func DoubleMin[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleMin", 32, e)
}

// DoubleMax returns the maximum Java doubleValue, or nil if no non-null
// numbers were extracted. JSON requires the aliases added by Coherence #264.
func DoubleMax[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleMax", 31, e)
}

type comparableAggregator[E any] struct {
	*abstractAggregator[E]
	Extractor  extractors.ValueExtractor[any, E] `json:"extractor"`
	Comparator extractors.Comparator[E]          `json:"comparator"`
	id         int32
}

func (a *comparableAggregator[E]) valid() bool {
	return !controls.Missing(a.Extractor) && extractors.IsValueComparator(a.Comparator)
}

func (a *comparableAggregator[E]) POFControl() ctl.Object {
	if !a.valid() {
		return ctl.Object{}
	}
	return ctl.New(a.id, false, ctl.Nested(a.Extractor), ctl.Nested(a.Comparator))
}

func (a *comparableAggregator[E]) MarshalJSON() ([]byte, error) {
	if !a.valid() {
		return nil, fmt.Errorf("%w: %s needs an extractor and a value comparator", pof.ErrUnsupported, a.Type)
	}
	type wire comparableAggregator[E]
	return json.Marshal((*wire)(a))
}

// ComparableMin returns the least non-null extracted value under order.
// For natural order pass extractors.Safe[E](true). An empty result is nil.
func ComparableMin[E any](e extractors.ValueExtractor[any, E], order extractors.Comparator[E]) Aggregator[E] {
	a := &comparableAggregator[E]{Extractor: e, Comparator: order, id: 25}
	a.abstractAggregator = newAbstractAggregator[E](minAggregatorType, a)
	return a
}

// ComparableMax returns the greatest non-null extracted value under order.
// For natural order pass extractors.Safe[E](true). An empty result is nil.
func ComparableMax[E any](e extractors.ValueExtractor[any, E], order extractors.Comparator[E]) Aggregator[E] {
	a := &comparableAggregator[E]{Extractor: e, Comparator: order, id: 24}
	a.abstractAggregator = newAbstractAggregator[E](maxAggregatorType, a)
	return a
}
