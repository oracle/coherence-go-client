/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

// NewUpdatingQueryCache allows changes only to present entries that match
// the frozen predicate at execution time. The new value may leave the view.
// No operation inserts a missing entry. Use [NewWritableQueryCache] when
// inserts are needed and membership depends only on the key.
func NewUpdatingQueryCache[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*WritableQueryCache[K, V], error) {
	view, err := NewContinuousQueryCache(ctx, source, predicate, options...)
	if err != nil {
		return nil, err
	}
	return &WritableQueryCache[K, V]{view: view, existingOnly: true}, nil
}

func (w *WritableQueryCache[K, V]) putGuard() filters.Filter {
	if w.existingOnly {
		return filters.And(filters.Present(), w.view.predicate)
	}
	return w.view.predicate
}

// PutAll applies guarded puts in input order under one deadline. It validates
// all keys and processors before dispatch and rejects duplicate wire keys.
// Each returned bool corresponds to one confirmed Put decision. On error,
// the returned prefix is complete, the failed request may have committed,
// and subsequent requests have not been sent. There is no rollback or replay.
// A nonzero source default returns [ErrGuardedExpiry] before dispatch.
func (w *WritableQueryCache[K, V]) PutAll(ctx context.Context, entries []Entry[K, V]) ([]bool, error) {
	return w.guardedPutAll(ctx, entries, nil)
}

// PutAllWithExpiry overrides the source default for every guarded put.
// Only zero is supported. An unsupported expiry rejects the entire batch.
func (w *WritableQueryCache[K, V]) PutAllWithExpiry(ctx context.Context, entries []Entry[K, V], ttl time.Duration) ([]bool, error) {
	return w.guardedPutAll(ctx, entries, &ttl)
}

func (w *WritableQueryCache[K, V]) guardedPutAll(ctx context.Context, entries []Entry[K, V], override *time.Duration) ([]bool, error) {
	if err := w.checkGuardedExpiry(ctx, override); err != nil {
		return nil, err
	}
	return w.putAll(ctx, entries, w.putGuard(), nil, 0)
}

func (w *WritableQueryCache[K, V]) putAll(ctx context.Context, entries []Entry[K, V], guard filters.Filter, proposals [][]byte, ttl time.Duration) ([]bool, error) {
	c := w.view
	g, err := c.admitWrite(ctx)
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	bc := c.bc
	ctx, cancel := queryContext(ctx, bc.session)
	defer cancel()
	keys := make([]K, len(entries))
	for i := range entries {
		keys[i] = entries[i].Key
	}
	frames, err := serializeKeys(bc.keySerializer, keys)
	if err != nil {
		return nil, err
	}
	agents := make([][]byte, len(entries))
	for i, row := range entries {
		if err = context.Cause(ctx); err != nil {
			return nil, err
		}
		if ttl != 0 {
			agents[i] = proposals[i]
			continue
		}
		var value any = row.Value
		if proposals != nil {
			value = frozenViewOperand(bc.format, proposals[i])
		}
		update := processors.ConditionalPut[any](guard, value)
		agents[i], err = bc.session.serializeControl(processors.Nop().When(guard).AndThen(update))
		if err != nil {
			return nil, err
		}
	}
	if err = bc.ensureClientConnectionContext(ctx); err != nil {
		return nil, err
	}
	confirmed := make([]bool, 0, len(entries))
	for i, k := range frames {
		if err = context.Cause(ctx); err != nil {
			return confirmed, err
		}
		if g.ctx.Err() != nil {
			return confirmed, ErrViewUnavailable
		}
		applied, err := w.applyPut(ctx, k, agents[i], ttl)
		if err != nil {
			g.lost(err)
			return confirmed, err
		}
		confirmed = append(confirmed, applied)
	}
	return confirmed, nil
}

func (w *WritableQueryCache[K, V]) applyPut(ctx context.Context, key, payload []byte, ttl time.Duration) (bool, error) {
	bc := w.view.bc
	if ttl != 0 {
		defer bc.session.fenceNear(bc.name, key)()
		_, err := bc.putFrame(ctx, key, payload, ttl)
		return err == nil, err
	}
	reply, err := invokePrepared[K, V, []any](ctx, bc, key, preparedProcessor{frame: payload})
	if err != nil {
		return false, err
	}
	return writeDecision(reply)
}

// InvokeViewFilter runs a processor on present entries matching both the
// source predicate and extra. Both conditions are checked again at the
// entry, even if a value changed during selection. As with [InvokeViewKeys],
// only reported rows are returned and an error can follow partial changes.
func InvokeViewFilter[K comparable, V, R any](ctx context.Context, w *WritableQueryCache[K, V], extra filters.Filter, p processors.Processor) ([]Entry[K, *R], error) {
	if w == nil || missingViewArgument(extra) || !filters.IsViewPredicate(extra) || missingViewArgument(p) {
		return nil, errors.New("filtered invocation requires a writable view, a stateless predicate and a processor")
	}
	c := w.view
	g, err := c.admitWrite(ctx)
	if err != nil {
		return nil, err
	}
	bc := c.bc
	ctx, cancel := queryContext(ctx, bc.session)
	defer cancel()
	scope, err := bc.session.freezePredicate(filters.And(c.predicate, extra))
	if err != nil {
		return nil, err
	}
	guarded := processors.Conditional(filters.And(filters.Present(), scope), p)
	agent, err := bc.session.serializeProcessor(guarded)
	if err != nil {
		return nil, err
	}
	if err = bc.ensureClientConnectionContext(ctx); err != nil {
		return nil, err
	}
	targets := bc.session.nearTargets(bc.name)
	defer targets.fence()()
	var result []Entry[K, *R]
	err = invokeRows(ctx, bc, targets, agent, nil, scope.frame, func(k *K, v *R) error {
		result = append(result, Entry[K, *R]{Key: *k, Value: v})
		return nil
	})
	if err != nil {
		g.lost(err)
	}
	return result, err
}

// Clear removes matching entries using the per-entry guard. Concurrent
// additions can remain and earlier removals can survive an error.
func (w *WritableQueryCache[K, V]) Clear(ctx context.Context) error {
	_, err := InvokeViewFilter[K, V, any](ctx, w, filters.Always(), processors.ConditionalRemove(filters.Always(), false))
	return err
}

func frozenViewOperand(format string, frame []byte) any {
	if format == "pof" {
		return ctl.FrozenOperand(frame[1:])
	}
	return json.RawMessage(frame[1:])
}
