/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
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

// Use the Java primitive aggregators explicitly. They have POF type IDs but
// no aliases in the stock JSON serializer. Substituting a BigDecimal control
// can change the result before the client sees it.
type primitiveAggregator[E processors.Number, R any] struct {
	*abstractAggregatorWithExtractor[E, R]
	id int32
}

func primitive[R any, E processors.Number](name string, id int32, e extractors.ValueExtractor[any, E]) Aggregator[R] {
	a := &primitiveAggregator[E, R]{id: id}
	a.abstractAggregatorWithExtractor = newAbstractAggregatorWithExtractor(name, e, a)
	return a
}

func (a *primitiveAggregator[E, R]) POFControl() ctl.Object {
	return numeric[E](a.id, *a.Extractor)
}

func (a *primitiveAggregator[E, R]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: %s requires a POF session", pof.ErrUnsupported, a.Type)
}

// LongSum sums non-null numbers using Java longValue and signed 64-bit
// arithmetic. Integer inputs retain all 64 bits. Floating inputs lose their
// fractional part. Sum overflow wraps. An empty selection returns nil.
// Requires a POF session.
func LongSum[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongSum", 38, e)
}

// LongMin returns the minimum Java longValue, or nil if no non-null
// numbers were extracted. Requires a POF session.
func LongMin[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongMin", 37, e)
}

// LongMax returns the maximum Java longValue, or nil if no non-null
// numbers were extracted. Requires a POF session.
func LongMax[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[int64] {
	return primitive[int64]("LongMax", 36, e)
}

// DoubleSum sums non-null numbers in Java double precision, or returns nil
// for an empty selection. Requires a POF session.
func DoubleSum[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleSum", 33, e)
}

// DoubleAverage averages non-null numbers in Java double precision, or
// returns nil for an empty selection. Requires a POF session.
func DoubleAverage[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleAverage", 30, e)
}

// DoubleMin returns the minimum Java doubleValue, or nil if no non-null
// numbers were extracted. Requires a POF session.
func DoubleMin[E processors.Number](e extractors.ValueExtractor[any, E]) Aggregator[float64] {
	return primitive[float64]("DoubleMin", 32, e)
}

// DoubleMax returns the maximum Java doubleValue, or nil if no non-null
// numbers were extracted. Requires a POF session.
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
