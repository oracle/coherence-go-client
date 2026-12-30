/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

func reductionPlan(a any, allowed map[string]struct{}) *ctl.Reduction {
	if p, ok := a.(interface {
		reductionPlan(map[string]struct{}) *ctl.Reduction
	}); ok {
		return p.reductionPlan(allowed)
	}
	return nil
}

func reducerKeys[K comparable](allowed map[string]struct{}) *ctl.Reduction {
	seen := make(returnedKeys)
	return &ctl.Reduction{Key: func(key any, root []byte) error {
		if err := seen.add(root, allowed, pof.ErrUnsupported); err != nil {
			return err
		}
		// A heterogeneous composite otherwise erases the declared key type.
		_, err := resultAs[K](key)
		return err
	}}
}
func (*projection[K, V]) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	return reducerKeys[K](allowed)
}
func (*reducerAggregator[K]) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	return reducerKeys[K](allowed)
}
func (p *priorityAggregator[R]) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	return reductionPlan(p.Aggregator, allowed)
}
func (g *groupByAggregatorImpl[G, T]) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	return groupedPlan(g.Agg, allowed)
}
func (g *tupleAggregator[T]) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	return groupedPlan(g.Aggregator, allowed)
}
func groupedPlan(a any, allowed map[string]struct{}) *ctl.Reduction {
	if group := reductionPlan(a, allowed); group != nil {
		return &ctl.Reduction{Group: group}
	}
	return nil
}
func (c *orderedComposite) reductionPlan(allowed map[string]struct{}) *ctl.Reduction {
	var p *ctl.Reduction
	for i, a := range c.Aggregators {
		if part := reductionPlan(a, allowed); part != nil {
			if p == nil {
				p = &ctl.Reduction{Parts: make([]*ctl.Reduction, len(c.Aggregators))}
			}
			p.Parts[i] = part
		}
	}
	return p
}
