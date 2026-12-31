/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Validate before conversion. A heterogeneous composite preserves the Java
// types of its children, so the typed converters never see those children.
func checkPOFShape(a, v any) error {
	if shape, ok := a.(interface{ checkShape(any) error }); ok {
		return shape.checkShape(v)
	}
	return nil
}

func (a *priorityAggregator[R]) checkShape(v any) error { return checkPOFShape(a.Aggregator, v) }
func (a *orderedComposite) checkShape(v any) error {
	items, err := a.fromPOF(v)
	if err != nil {
		return err
	}
	for i, item := range items {
		if err = checkPOFShape(a.Aggregators[i], item); err != nil {
			return fmt.Errorf("POF composite child %d: %w", i, err)
		}
	}
	return nil
}

func (a *topNAggregator[E, R]) checkShape(v any) error {
	items, err := resultAs[pof.ResultArray](v)
	if err != nil {
		return err
	}
	if len(items) > a.Results {
		return fmt.Errorf("POF top results exceed limit %d", a.Results)
	}
	return nil
}

func (*distinctAggregator[E, R]) checkShape(v any) error {
	_, err := resultAs[[]any](v)
	return err
}

func (*projection[K, V]) checkShape(v any) error { _, err := resultAs[pof.ResultMap](v); return err }
func (*reducerAggregator[K]) checkShape(v any) error {
	_, err := resultAs[pof.ResultMap](v)
	return err
}

func (g *groupByAggregatorImpl[G, T]) checkShape(v any) error { return checkPOFGroups(v, g.Agg, 0) }
func (g *tupleAggregator[T]) checkShape(v any) error          { return checkPOFGroups(v, g.Aggregator, g.width) }
func checkPOFGroups(v, child any, width int) error {
	rows, err := resultAs[pof.ResultMap](v)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if width > 0 {
			key, ok := row.Key.([]any)
			if !ok || len(key) != width {
				return fmt.Errorf("expected a group key with %d fields", width)
			}
		}
		if err = checkPOFShape(child, row.Value); err != nil {
			return err
		}
	}
	return nil
}
