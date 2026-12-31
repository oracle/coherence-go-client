/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

func TestNestedValidation(t *testing.T) {
	type optionalFilter struct{ filters.Filter }
	type optionalProcessor struct{ processors.Processor }
	var f *optionalFilter
	var p *optionalProcessor
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	bc.nearCache.Put(0, "resident")
	// An accidental RPC panics immediately on the embedded nil client.
	bc.client = &nearTestClient{}
	ctx := t.Context()
	for i, proc := range []processors.Processor{
		nil, p, processors.Nop().When(nil), processors.Nop().When(f),
		processors.Conditional(filters.Always(), nil), processors.Conditional(filters.Always(), p),
		processors.ConditionalPut(nil, 0), processors.ConditionalPutReturning(f, 0),
		processors.ConditionalRemove(filters.Not(f)),
		processors.ConditionalPutAll(filters.And(nil, filters.Always()), map[int]string{0: "bad"}),
		processors.Nop().AndThen(p), processors.Nop().AndThen(processors.Nop()).AndThen(nil),
		processors.Priority(0, 0, 0, p), processors.Priority(0, 0, 0, processors.Nop().When(filters.Any(f))),
	} {
		if _, err := Invoke[int, string, any](ctx, m, 0, proc); err == nil {
			t.Errorf("case %d: unary accepted", i)
		}
		if err := InvokeAllKeysBlind(ctx, m, []int{0}, proc); err == nil {
			t.Errorf("case %d: keys accepted", i)
		}
		if err := InvokeAllFilterBlind(ctx, m, filters.Always(), proc); err == nil {
			t.Errorf("case %d: filter accepted", i)
		}
	}
	for _, predicate := range []filters.Filter{filters.Not(nil), filters.Any(filters.Always(), f), filters.And(nil, filters.Always())} {
		if err := InvokeAllFilterBlind(ctx, m, predicate, processors.Nop()); err == nil {
			t.Error("incomplete filter accepted")
		}
	}
	if bc.nearCache.Get(0) == nil {
		t.Fatal("invalid invocation evicted resident")
	}
}
