/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// ErrViewProposal identifies a proposed value outside the writable view.
// No member of the batch has been dispatched.
var ErrViewProposal = errors.New("proposed value does not match the view")

// ProposedQueryCache admits puts according to the proposed entry. It
// exposes no arbitrary entry processors or per-entry expiration options.
type ProposedQueryCache[K comparable, V int32 | string] struct {
	writer *WritableQueryCache[K, V]
	guard  *viewPredicate
	accept func(V) bool
}

// NewProposedQueryCache permits missing, null and excluded entries to
// enter the view and matching entries to be replaced. The proposed value
// must satisfy scalar identity comparisons (equal, unequal, ordered or
// between), optionally conjoined with key predicates. The key condition
// executes at the entry during each put. There is no test of the previous
// value and no compare-and-set guarantee. Use NewUpdatingQueryCache for
// the separate policy that tests the current entry.
func NewProposedQueryCache[K comparable, V int32 | string](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*ProposedQueryCache[K, V], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("a proposed-value view requires a source")
	}
	keys, accept, err := filters.SplitProposal[V](predicate)
	if err != nil {
		return nil, err
	}
	guard, err := source.getBaseClient().session.freezePredicate(keys)
	if err != nil {
		return nil, err
	}
	view, err := NewContinuousQueryCache(ctx, source, predicate, options...)
	if err != nil {
		return nil, err
	}
	return &ProposedQueryCache[K, V]{writer: &WritableQueryCache[K, V]{view: view}, guard: guard, accept: accept}, nil
}

// View returns the committed, read-only source image.
func (w *ProposedQueryCache[K, V]) View() *ContinuousQueryCache[K, V] { return w.writer.View() }

// Close withdraws this view. The caller retains the backing map.
func (w *ProposedQueryCache[K, V]) Close() { w.writer.Close() }

// Remove only removes a present entry that currently matches the full predicate.
func (w *ProposedQueryCache[K, V]) Remove(ctx context.Context, key K) (bool, error) {
	return w.writer.Remove(ctx, key)
}

// Put returns ErrViewProposal for an excluded value and false with no
// error when the server rejects the key. A lost reply can follow a commit.
func (w *ProposedQueryCache[K, V]) Put(ctx context.Context, key K, value V) (bool, error) {
	applied, err := w.PutAll(ctx, []Entry[K, V]{{Key: key, Value: value}})
	return len(applied) == 1 && applied[0], err
}

// PutAll validates all proposed values and prepares all processors before
// sending the first request. Keys are checked individually on the server.
// On failure only the confirmed prefix is returned. There is no rollback
// or automatic retry. Concurrent writers can replace an accepted value.
func (w *ProposedQueryCache[K, V]) PutAll(ctx context.Context, entries []Entry[K, V]) ([]bool, error) {
	// Capture immutable scalars once. Even a custom key marshaler cannot
	// substitute another value between validation and processor encoding.
	batch := make([]Entry[K, V], len(entries))
	for i, row := range entries {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if !w.accept(row.Value) {
			return nil, fmt.Errorf("%w at index %d", ErrViewProposal, i)
		}
		batch[i] = row
	}
	return w.writer.putAll(ctx, batch, w.guard)
}
