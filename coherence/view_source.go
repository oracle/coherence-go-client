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
)

// SourceView exposes a continuous view's original backing-map scope to
// AggregateView. Values, keys, local and server projections, and writable
// views all keep the same frozen membership predicate.
type SourceView[K comparable, V any] interface {
	sourceView() *ContinuousQueryCache[K, V]
}

func (c *ContinuousQueryCache[K, V]) sourceView() *ContinuousQueryCache[K, V]   { return c }
func (c *ContinuousKeySet[K, V]) sourceView() *ContinuousQueryCache[K, V]       { return c.view }
func (c *ProjectedQueryCache[K, V, E]) sourceView() *ContinuousQueryCache[K, V] { return c.view }
func (c *WritableQueryCache[K, V]) sourceView() *ContinuousQueryCache[K, V]     { return c.view }

func (c *ContinuousQueryCache[K, V]) admitSource(ctx context.Context) (*viewGeneration[K, V], error) {
	if c == nil {
		return nil, ErrViewClosed
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active, c.readErrorLocked()
}

// Bind reads to the admitting generation. A close or gap interrupts the
// underlying request and invalidates even a late successful reply.
func sourceRead[K comparable, V, R any](ctx context.Context, c *ContinuousQueryCache[K, V], read func(context.Context) (R, error)) (R, error) {
	var zero R
	g, err := c.admitSource(ctx)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	result, err := read(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if stateErr := c.readErrorLocked(); stateErr != nil {
		return zero, stateErr
	}
	if c.active != g {
		return zero, ErrViewUnavailable
	}
	if cause := context.Cause(ctx); cause != nil {
		return zero, cause
	}
	if err != nil {
		return zero, err
	}
	return result, nil
}

// AggregateView runs one remote aggregation on the source entries currently
// matching the frozen predicate. It sees original values even for projections.
// This is a new server query and can differ from the local image. A withdrawn
// generation cannot return an answer.
func AggregateView[K comparable, V, R any](ctx context.Context, view SourceView[K, V], agg aggregators.Aggregator[R]) (*R, error) {
	if view == nil || (reflect.ValueOf(view).Kind() == reflect.Pointer && reflect.ValueOf(view).IsNil()) || agg == nil {
		return nil, errors.New("view aggregation requires a view and an aggregator")
	}
	c := view.sourceView()
	return sourceRead(ctx, c, func(ctx context.Context) (*R, error) { return AggregateFilter(ctx, c.source, c.predicate, agg) })
}

// GetFromSource checks the key and the frozen predicate together on the
// server. It bypasses near caches and leaves the local keys-only image alone.
// A missing or excluded key returns (nil,false,nil). A matching stored null
// returns (nil,true,nil). As in repairs, keys that cannot be embedded in a
// restriction require a filtered scan.
func (s *ContinuousKeySet[K, V]) GetFromSource(ctx context.Context, key K) (*V, bool, error) {
	c := s.view
	type match struct {
		value   *V
		present bool
	}
	m, err := sourceRead(ctx, c, func(ctx context.Context) (match, error) {
		ctx, cancel := queryContext(ctx, c.bc.session)
		defer cancel()
		plan, err := c.bc.reconciliationKeys(ctx, []K{key})
		if err != nil {
			return match{}, err
		}
		if err = c.bc.ensureClientConnectionContext(ctx); err != nil {
			return match{}, err
		}
		var result match
		err = c.bc.readRepairs(ctx, c.predicate, plan, func(ctx context.Context, frame []byte, emit func([]byte, []byte) error) error {
			return c.bc.queryEntries(ctx, frame, nil, emit)
		}, func(_ string, data []byte) error {
			value, err := c.bc.valueSerializer.Deserialize(data)
			result = match{value, true}
			return err
		})
		return result, err
	})
	return m.value, m.present, err
}

// InvokeView runs a processor on one existing entry in a writable key scope.
// The server evaluates membership and presence atomically with execution.
// A nil result can mean a failed condition or a processor returning null.
// A failed RPC may have changed the entry. The view reconciles without
// replaying the operation. As with Put, closing does not cancel admitted writes.
func InvokeView[K comparable, V, R any](ctx context.Context, w *WritableQueryCache[K, V], key K, p processors.Processor) (*R, error) {
	if w == nil || p == nil || (reflect.ValueOf(p).Kind() == reflect.Pointer && reflect.ValueOf(p).IsNil()) {
		return nil, errors.New("view invocation requires a writable view and a processor")
	}
	c := w.view
	g, err := c.admitSource(ctx)
	if err != nil {
		return nil, err
	}
	guarded := processors.Conditional(filters.And(filters.Present(), c.predicate), p)
	result, err := Invoke[K, V, R](ctx, c.source, key, guarded)
	if err != nil {
		g.lost(err)
	}
	return result, err
}
