/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// GetAllFromSource returns matching source entries in first-request order.
// Duplicate requests coalesce by serialized identity. A nil value denotes
// a matching null. Absent and excluded keys have no row. All chunks share
// one deadline. A failed chunk or a change of generation discards all rows.
func (s *ContinuousKeySet[K, V]) GetAllFromSource(ctx context.Context, keys []K) ([]Entry[K, *V], error) {
	if s == nil {
		return nil, ErrViewClosed
	}
	c := s.view
	return sourceRead(ctx, c, func(ctx context.Context) ([]Entry[K, *V], error) {
		ctx, cancel := queryContext(ctx, c.bc.session)
		defer cancel()
		plan, err := c.bc.reconciliationKeys(ctx, keys)
		if err != nil || len(plan.order) == 0 {
			return nil, err
		}
		if err = c.bc.ensureClientConnectionContext(ctx); err != nil {
			return nil, err
		}
		values := make(map[string]*V, len(plan.order))
		err = c.bc.readRepairs(ctx, c.predicate, plan, func(ctx context.Context, frame []byte, emit func([]byte, []byte) error) error {
			return c.bc.queryEntries(ctx, frame, nil, emit)
		}, func(raw string, data []byte) error {
			v, err := c.bc.valueSerializer.Deserialize(data)
			if err == nil {
				values[raw] = v
			}
			return err
		})
		if err != nil {
			return nil, err
		}
		rows := make([]Entry[K, *V], 0, len(values))
		for _, raw := range plan.order {
			if v, ok := values[raw]; ok {
				rows = append(rows, Entry[K, *V]{Key: plan.want[raw], Value: v})
			}
		}
		return rows, nil
	})
}

// AggregateViewFilter intersects an additional value or key predicate
// with the frozen source scope. Projections always use original values.
func AggregateViewFilter[K comparable, V, R any](ctx context.Context, view SourceView[K, V], extra filters.Filter, agg aggregators.Aggregator[R]) (*R, error) {
	if missingViewArgument(extra) || !filters.IsViewPredicate(extra) {
		return nil, errors.New("view aggregation requires a stateless predicate")
	}
	return aggregateScope(ctx, view, agg, func(_ context.Context, c *ContinuousQueryCache[K, V]) (filters.Filter, error) {
		return filters.And(c.predicate, extra), nil
	})
}

// AggregateViewKeys evaluates one aggregate over the intersection of keys
// and the frozen source predicate. Only reproducible server-side restrictions
// are supported. Empty keys select no entries. Duplicate keys count once.
func AggregateViewKeys[K comparable, V, R any](ctx context.Context, view SourceView[K, V], keys []K, agg aggregators.Aggregator[R]) (*R, error) {
	return aggregateScope(ctx, view, agg, func(ctx context.Context, c *ContinuousQueryCache[K, V]) (filters.Filter, error) {
		plan, err := c.bc.reconciliationKeys(ctx, keys)
		if err != nil {
			return nil, err
		}
		if !plan.restrict {
			return nil, errors.New("cannot express these keys in a source aggregation")
		}
		allowed := make(encodedKeySet, len(plan.order))
		unique := make([]K, len(plan.order))
		for i, raw := range plan.order {
			unique[i] = plan.want[raw]
			allowed[raw[1:]] = struct{}{}
		}
		// Use the same boxed key operands as repairs, but never split a
		// reduction into independently aggregated chunks.
		var restriction filters.Filter = filters.Never()
		if len(unique) > 0 {
			restriction = filters.InKeySet(c.predicate, unique...)
		}
		frame, err := c.bc.session.encodeControl(restriction)
		if err != nil {
			return nil, err
		}
		return &viewPredicate{Frozen: ctl.Frozen(frame[1:]), frame: frame, selectedKeys: allowed}, nil
	})
}

func aggregateScope[K comparable, V, R any](ctx context.Context, view SourceView[K, V], agg aggregators.Aggregator[R], scope func(context.Context, *ContinuousQueryCache[K, V]) (filters.Filter, error)) (*R, error) {
	if missingViewArgument(view) || missingViewArgument(agg) {
		return nil, errors.New("view aggregation requires a view and an aggregator")
	}
	c := view.sourceView()
	return sourceRead(ctx, c, func(ctx context.Context) (*R, error) {
		predicate, err := scope(ctx, c)
		if err != nil {
			return nil, err
		}
		return AggregateFilter(ctx, c.source, predicate, agg)
	})
}

// InvokeViewKeys executes a processor against existing entries in a writable
// key scope. The server checks each entry atomically. Returned rows describe
// only reported results. On error earlier rows can be returned and mutations
// may already have committed. The operation is never replayed.
func InvokeViewKeys[K comparable, V, R any](ctx context.Context, w *WritableQueryCache[K, V], keys []K, p processors.Processor) ([]Entry[K, *R], error) {
	if w == nil || missingViewArgument(p) {
		return nil, errors.New("view invocation requires a writable view and a processor")
	}
	c := w.view
	g, err := c.admitWrite(ctx)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	bc := c.bc
	ctx, cancel := queryContext(ctx, bc.session)
	defer cancel()
	frames, err := serializeKeys(bc.keySerializer, keys)
	if err != nil {
		return nil, err
	}
	guard := processors.Conditional(filters.And(filters.Present(), c.predicate), p)
	agent, err := bc.session.serializeProcessor(guard)
	if err != nil {
		return nil, err
	}
	if err = bc.ensureClientConnectionContext(ctx); err != nil {
		return nil, err
	}
	targets := bc.session.nearTargets(bc.name)
	finish := targets.fence(frames...)
	defer finish()
	var result []Entry[K, *R]
	err = invokeRows(ctx, bc, targets, agent, frames, nil, func(key *K, value *R) error {
		result = append(result, Entry[K, *R]{Key: *key, Value: value})
		return nil
	})
	if err != nil {
		g.lost(err)
	}
	return result, err
}

func missingViewArgument(v any) bool {
	return v == nil || (reflect.ValueOf(v).Kind() == reflect.Pointer && reflect.ValueOf(v).IsNil())
}
