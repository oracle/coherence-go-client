/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"math"
	"reflect"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

func (*countAggregator) POFControl() ctl.Object { return ctl.New(28) }

// Numeric controls bind only the Java number representations supported by
// the Go codec. In particular a uint extractor must not silently change sign.
func numeric[E any](id int32, e any) ctl.Object {
	switch reflect.TypeFor[E]() {
	case reflect.TypeFor[int](), reflect.TypeFor[int16](), reflect.TypeFor[int32](), reflect.TypeFor[int64](), reflect.TypeFor[float32](), reflect.TypeFor[float64]():
	default:
		return ctl.Object{}
	}
	if id == 24 || id == 25 {
		return ctl.New(id, false, ctl.Nested(e), nil)
	}
	return ctl.New(id, false, ctl.Nested(e))
}

func (a *averageAggregator[E]) POFControl() ctl.Object { return numeric[E](20, *a.Extractor) }
func (a *sumAggregator[E, R]) POFControl() ctl.Object  { return numeric[E](23, *a.Extractor) }
func (a *maxAggregator[E, R]) POFControl() ctl.Object  { return numeric[E](24, *a.Extractor) }
func (a *minAggregator[E, R]) POFControl() ctl.Object  { return numeric[E](25, *a.Extractor) }
func (a *distinctAggregator[E, R]) POFControl() ctl.Object {
	return ctl.New(29, false, ctl.Nested(*a.Extractor))
}
func (a *reducerAggregator[K]) POFControl() ctl.Object {
	return ctl.New(250, false, ctl.Nested(*a.Extractor))
}
func (a *projection[K, V]) POFControl() ctl.Object {
	return ctl.New(250, false, ctl.Nested(a.Extractor))
}

func (a *topNAggregator[E, R]) POFControl() ctl.Object {
	if a.Results <= 0 || a.Results > math.MaxInt32 {
		return ctl.Object{}
	}
	return ctl.New(252, false, ctl.Nested(*a.Extractor), ctl.Nested(a.Comparator), ctl.PrimitiveInt(a.Results))
}

func (a *groupByAggregatorImpl[G, T]) POFControl() ctl.Object {
	// MultiExtractor returns a collection, which cannot be a Go group key.
	e, ok := (*a.Extractor).(ctl.Encoder)
	if !ok || e.POFControl().ID == 54 {
		return ctl.Object{}
	}
	var having any
	if a.Fltr != nil {
		having = ctl.Nested(a.Fltr)
	}
	return ctl.New(34, ctl.Nested(e), ctl.Nested(a.Agg), having)
}

func (a *priorityAggregator[R]) POFControl() ctl.Object {
	if a.SchedulingPriority < 0 || a.SchedulingPriority > 2 || a.ExecutionTimeout < -1 || a.RequestTimeout < -1 {
		return ctl.Object{}
	}
	// AbstractPriorityTask owns fields 0..2. Its first int is always explicit.
	fields := make([]any, 11)
	fields[0] = int32(a.SchedulingPriority)
	fields[1] = ctl.PrimitiveLong(a.ExecutionTimeout)
	fields[2] = ctl.PrimitiveLong(a.RequestTimeout)
	for i := 3; i < 10; i++ {
		fields[i] = ctl.Omit{}
	}
	fields[10] = ctl.Nested(a.Aggregator)
	return ctl.New(39, fields...)
}

func (*abstractAggregator[R]) isAggregator() {}

func (a *orderedComposite) POFControl() ctl.Object {
	if len(a.Aggregators) == 0 {
		return ctl.Object{}
	}
	for _, child := range a.Aggregators {
		if _, ok := child.(interface{ isAggregator() }); !ok {
			return ctl.Object{}
		}
	}
	return ctl.New(26, ctl.Children(a.Aggregators))
}
