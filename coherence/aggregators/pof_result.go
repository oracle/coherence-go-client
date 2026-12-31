/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"fmt"
	"math/big"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// DecodePOFResult adapts an aggregation reply to the result type declared by
// its Go builder. Group and priority delegate to the wrapped aggregator.
func DecodePOFResult[R any](a Aggregator[R], codec *pof.Codec, data []byte) (*R, error) {
	return DecodeSelectedPOFResult(a, codec, data, nil)
}

// DecodeSelectedPOFResult checks embedded reducer keys against the requested
// POF roots without the format prefix. A nil set allows any key.
func DecodeSelectedPOFResult[R any](a Aggregator[R], codec *pof.Codec, data []byte, allowed map[string]struct{}) (*R, error) {
	if recorder, ok := a.(*queryRecorderAggregator[R]); ok {
		return recorder.decodeRecord(data)
	}
	v, err := codec.DecodeReduction(data, reductionPlan(a, allowed))
	if err == nil {
		err = checkPOFShape(a, v)
	}
	if err != nil || v == nil {
		return nil, err
	}
	result, err := aggregateValue(a, v)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func aggregateValue[R any](a Aggregator[R], v any) (R, error) {
	if decoder, ok := a.(interface{ fromPOF(any) (R, error) }); ok {
		return decoder.fromPOF(v)
	}
	return resultAs[R](v)
}

func resultAs[T any](v any) (T, error) {
	var zero T
	if v == nil && reflect.TypeFor[T]().Kind() == reflect.Interface {
		return zero, nil
	}
	if n, ok := v.(int32); ok && reflect.TypeFor[T]() == reflect.TypeFor[int]() {
		v = int(n)
	}
	result, ok := v.(T)
	if !ok {
		return zero, fmt.Errorf("POF aggregation: expected %v, got %T", reflect.TypeFor[T](), v)
	}
	return result, nil
}

// Only Count widens Java Integer to the int64 promised by the Go API.
func (*countAggregator) fromPOF(v any) (int64, error) {
	n, err := resultAs[int32](v)
	return int64(n), err
}

func decimalResult(v any) (big.Rat, error) {
	d, err := resultAs[pof.Decimal](v)
	if err != nil {
		return big.Rat{}, err
	}
	return d.Rat(), nil
}

func (*sumAggregator[E, R]) fromPOF(v any) (big.Rat, error)  { return decimalResult(v) }
func (*averageAggregator[E]) fromPOF(v any) (big.Rat, error) { return decimalResult(v) }
func (a *priorityAggregator[R]) fromPOF(v any) (R, error)    { return aggregateValue(a.Aggregator, v) }

func (a *orderedComposite) fromPOF(v any) ([]any, error) {
	items, err := resultAs[[]any](v)
	if err != nil {
		return nil, err
	}
	if len(items) != len(a.Aggregators) {
		return nil, fmt.Errorf("POF composite: got %d results for %d aggregators", len(items), len(a.Aggregators))
	}
	return items, nil
}

func listResult[R any](values []any) ([]R, error) {
	items := make([]R, len(values))
	for i, v := range values {
		item, err := resultAs[R](v)
		if err != nil {
			return nil, err
		}
		items[i] = item
	}
	return items, nil
}

func (*distinctAggregator[E, R]) fromPOF(v any) ([]R, error) {
	values, err := resultAs[[]any](v)
	if err != nil {
		return nil, err
	}
	return listResult[R](values)
}

func (*topNAggregator[E, R]) fromPOF(v any) ([]R, error) {
	values, err := resultAs[pof.ResultArray](v)
	if err != nil {
		return nil, err
	}
	return listResult[R](values)
}

func mapResult[K comparable, V any](v any, decode func(any) (V, error)) (AggregationResult[K, V], error) {
	pairs, err := resultAs[pof.ResultMap](v)
	if err != nil {
		return AggregationResult[K, V]{}, err
	}
	entries := make([]Entry[K, V], len(pairs))
	for i, pair := range pairs {
		key, err := resultAs[K](pair.Key)
		if err != nil {
			return AggregationResult[K, V]{}, err
		}
		value, err := decode(pair.Value)
		if err != nil {
			return AggregationResult[K, V]{}, err
		}
		entries[i] = Entry[K, V]{Key: key, Value: value}
	}
	return AggregationResult[K, V]{Entries: entries}, nil
}

func (a *groupByAggregatorImpl[G, T]) fromPOF(v any) (AggregationResult[G, T], error) {
	return mapResult[G](v, func(child any) (T, error) { return aggregateValue(a.Agg, child) })
}

func (*projection[K, V]) fromPOF(v any) (AggregationResult[K, V], error) {
	return mapResult[K](v, resultAs[V])
}

func (*reducerAggregator[K]) fromPOF(v any) (ReducerResult[K], error) {
	m, err := mapResult[K](v, func(value any) ([]any, error) {
		if fields, ok := value.([]any); ok {
			return fields, nil
		}
		return []any{value}, nil
	})
	return ReducerResult[K](m), err
}
