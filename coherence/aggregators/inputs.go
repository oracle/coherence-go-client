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
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

func (c *orderedComposite) MarshalJSON() ([]byte, error) {
	if len(c.Aggregators) == 0 {
		return nil, fmt.Errorf("composite requires at least one aggregator")
	}
	for i, child := range c.Aggregators {
		if _, ok := child.(interface{ isAggregator() }); !ok || controls.Missing(child) {
			return nil, fmt.Errorf("composite requires an aggregator at index %d", i)
		}
	}
	type wire orderedComposite
	return json.Marshal((*wire)(c))
}

func (a *priorityAggregator[R]) MarshalJSON() ([]byte, error) {
	if controls.Missing(a.Aggregator) || !ctl.ValidPriority(a.ExecutionTimeout, a.RequestTimeout, a.SchedulingPriority) {
		return nil, fmt.Errorf("invalid priority aggregator or scheduling options")
	}
	type wire priorityAggregator[R]
	return json.Marshal((*wire)(a))
}

func marshalExtracting[T any](wire any, extractor *T) ([]byte, error) {
	if extractor == nil || controls.Missing(*extractor) {
		return nil, fmt.Errorf("aggregate requires a value extractor")
	}
	return json.Marshal(wire)
}

func (a *averageAggregator[E]) MarshalJSON() ([]byte, error) {
	type wire averageAggregator[E]
	return marshalExtracting((*wire)(a), a.Extractor)
}
func (a *sumAggregator[E, R]) MarshalJSON() ([]byte, error) {
	type wire sumAggregator[E, R]
	return marshalExtracting((*wire)(a), a.Extractor)
}
func (a *minAggregator[E, R]) MarshalJSON() ([]byte, error) {
	type wire minAggregator[E, R]
	return marshalExtracting((*wire)(a), a.Extractor)
}
func (a *maxAggregator[E, R]) MarshalJSON() ([]byte, error) {
	type wire maxAggregator[E, R]
	return marshalExtracting((*wire)(a), a.Extractor)
}
func (a *projection[K, V]) MarshalJSON() ([]byte, error) {
	type wire projection[K, V]
	return marshalExtracting((*wire)(a), &a.Extractor)
}
func (a *reducerAggregator[K]) MarshalJSON() ([]byte, error) {
	type wire reducerAggregator[K]
	return marshalExtracting((*wire)(a), a.Extractor)
}
func (a *distinctAggregator[E, R]) MarshalJSON() ([]byte, error) {
	type wire distinctAggregator[E, R]
	return marshalExtracting((*wire)(a), a.Extractor)
}
