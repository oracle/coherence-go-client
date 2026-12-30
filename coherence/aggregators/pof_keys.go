/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"

func reductionPlan(a any) *ctl.Reduction {
	if p, ok := a.(interface{ reductionPlan() *ctl.Reduction }); ok {
		return p.reductionPlan()
	}
	return nil
}

func reducerKeys[K comparable]() *ctl.Reduction {
	return &ctl.Reduction{Key: func(key any) error {
		// A heterogeneous composite otherwise erases the declared key type.
		_, err := resultAs[K](key)
		return err
	}}
}
func (*projection[K, V]) reductionPlan() *ctl.Reduction              { return reducerKeys[K]() }
func (*reducerAggregator[K]) reductionPlan() *ctl.Reduction          { return reducerKeys[K]() }
func (p *priorityAggregator[R]) reductionPlan() *ctl.Reduction       { return reductionPlan(p.Aggregator) }
func (g *groupByAggregatorImpl[G, T]) reductionPlan() *ctl.Reduction { return groupedPlan(g.Agg) }
func (g *tupleAggregator[T]) reductionPlan() *ctl.Reduction          { return groupedPlan(g.Aggregator) }
func groupedPlan(a any) *ctl.Reduction {
	if group := reductionPlan(a); group != nil {
		return &ctl.Reduction{Group: group}
	}
	return nil
}
func (c *orderedComposite) reductionPlan() *ctl.Reduction {
	var p *ctl.Reduction
	for i, a := range c.Aggregators {
		if part := reductionPlan(a); part != nil {
			if p == nil {
				p = &ctl.Reduction{Parts: make([]*ctl.Reduction, len(c.Aggregators))}
			}
			p.Parts[i] = part
		}
	}
	return p
}
