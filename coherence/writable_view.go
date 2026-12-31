/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

// WritableQueryCache permits guarded writes through a continuous query.
// The constructor determines whether a put can insert a missing entry.
// Local reads observe committed changes asynchronously.
type WritableQueryCache[K comparable, V any] struct {
	view         *ContinuousQueryCache[K, V]
	existingOnly bool
}

// NewWritableQueryCache accepts key predicates such as filters.Equal with
// extractors.Key, their logical combinations, and constants. Changing the
// value cannot cause the entry to leave such a view. Call Close when done.
func NewWritableQueryCache[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*WritableQueryCache[K, V], error) {
	if !filters.IsKeyPredicate(predicate) {
		return nil, errors.New("a writable view requires a key-only predicate")
	}
	view, err := NewContinuousQueryCache(ctx, source, predicate, options...)
	if err != nil {
		return nil, err
	}
	return &WritableQueryCache[K, V]{view: view}, nil
}

// View exposes the read-only image, change stream and lifecycle of this handle.
func (w *WritableQueryCache[K, V]) View() *ContinuousQueryCache[K, V] { return w.view }

// Close withdraws the view and prevents new writes. It leaves the source
// and writes already admitted under their caller's context alone.
func (w *WritableQueryCache[K, V]) Close() { w.view.Close() }

// Put writes a matching key. An updating view additionally requires a
// present entry whose current value matches. False with no error
// means the predicate rejected the write. A transport failure after dispatch
// can leave the outcome unknown. The client never replays a write.
// A nonzero source default returns [ErrGuardedExpiry] before dispatch.
func (w *WritableQueryCache[K, V]) Put(ctx context.Context, key K, value V) (bool, error) {
	return w.guardedPut(ctx, key, value, nil)
}

// PutWithExpiry overrides the source default. Pass zero to accept ordinary
// processor expiry. The guard and change must execute in one operation.
func (w *WritableQueryCache[K, V]) PutWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (bool, error) {
	return w.guardedPut(ctx, key, value, &ttl)
}

func (w *WritableQueryCache[K, V]) guardedPut(ctx context.Context, key K, value V, override *time.Duration) (bool, error) {
	if err := w.checkGuardedExpiry(ctx, override); err != nil {
		return false, err
	}
	guard := w.putGuard()
	// An interface operand keeps false, zero and empty string in JSON.
	return w.apply(ctx, key, guard, processors.ConditionalPut[any](guard, value))
}

// Remove removes a matching entry. False with no error means the key did
// not match or the entry was already absent.
func (w *WritableQueryCache[K, V]) Remove(ctx context.Context, key K) (bool, error) {
	guard := filters.And(filters.Present(), w.view.predicate)
	return w.apply(ctx, key, guard, processors.ConditionalRemove(guard, false))
}

func (w *WritableQueryCache[K, V]) apply(ctx context.Context, key K, guard filters.Filter, update processors.Processor) (bool, error) {
	c := w.view
	generation, err := c.admitWrite(ctx)
	if err != nil {
		return false, err
	}
	// A conditional put or remove alone returns null on success. Capture
	// the decision on the same entry before changing it, inside one invoke.
	p := processors.Nop().When(guard).AndThen(update)
	result, err := Invoke[K, V, []any](ctx, c.source, key, p)
	var applied bool
	if err == nil {
		applied, err = writeDecision(result)
	}
	if err != nil {
		// Losing the reply cannot establish whether the mutation committed.
		// Reconcile only the generation that admitted the operation.
		generation.lost(err)
	}
	return applied, err
}

func writeDecision(result *[]any) (bool, error) {
	if result == nil || len(*result) != 2 || (*result)[1] != nil || ((*result)[0] != nil && (*result)[0] != true) {
		return false, errors.New("invalid writable view processor result")
	}
	return (*result)[0] != nil, nil
}
