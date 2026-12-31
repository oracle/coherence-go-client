/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"
	"slices"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// StreamKeysFromSource queries keys matching both the view and an extra
// stateless predicate. Pass filters.Always() for the entire view scope.
// Iteration starts a fresh server query and may see changes ahead of Snapshot.
// Break to cancel. A view gap or close stops delivery with an error.
func (s *ContinuousKeySet[K, V]) StreamKeysFromSource(ctx context.Context, extra filters.Filter) iter.Seq2[K, error] {
	return streamViewSource(ctx, s, extra, func(ctx context.Context, m NamedMap[K, V], f filters.Filter) iter.Seq2[K, error] {
		return StreamKeys(ctx, m, f)
	})
}

// StreamEntriesFromSource queries matching source entries as in
// [ContinuousKeySet.StreamKeysFromSource]. Optionally supply one OrderBy.
// Values are never added to the view. A mapped null has a nil value.
func (s *ContinuousKeySet[K, V]) StreamEntriesFromSource(ctx context.Context, extra filters.Filter, order ...QueryOrder) iter.Seq2[Entry[K, *V], error] {
	orders := slices.Clone(order)
	return streamViewSource(ctx, s, extra, func(ctx context.Context, m NamedMap[K, V], f filters.Filter) iter.Seq2[Entry[K, *V], error] {
		return StreamEntries(ctx, m, f, orders...)
	})
}

// StreamValuesFromSource queries matching source values as in
// [ContinuousKeySet.StreamEntriesFromSource]. Duplicates and nulls are retained.
func (s *ContinuousKeySet[K, V]) StreamValuesFromSource(ctx context.Context, extra filters.Filter, order ...QueryOrder) iter.Seq2[*V, error] {
	orders := slices.Clone(order)
	return streamViewSource(ctx, s, extra, func(ctx context.Context, m NamedMap[K, V], f filters.Filter) iter.Seq2[*V, error] {
		return StreamValues(ctx, m, f, orders...)
	})
}

func streamViewSource[K comparable, V, R any](parent context.Context, s *ContinuousKeySet[K, V], extra filters.Filter, query func(context.Context, NamedMap[K, V], filters.Filter) iter.Seq2[R, error]) iter.Seq2[R, error] {
	return func(yield func(R, error) bool) {
		var zero R
		if s == nil {
			yield(zero, ErrViewClosed)
			return
		}
		c := s.view
		g, err := c.admitSource(parent)
		if err != nil {
			yield(zero, err)
			return
		}
		if missingViewArgument(extra) || !filters.IsViewPredicate(extra) {
			yield(zero, errors.New("source query requires a stateless predicate"))
			return
		}
		ctx, cancel := queryContext(parent, c.bc.session)
		defer cancel()
		stop := context.AfterFunc(g.ctx, cancel)
		defer stop()
		for row, rowErr := range query(ctx, c.source, filters.And(c.predicate, extra)) {
			if err := c.sourceReadError(ctx, g); err != nil {
				yield(zero, err)
				return
			}
			if !yield(row, rowErr) || rowErr != nil {
				return
			}
		}
		if err := c.sourceReadError(ctx, g); err != nil {
			yield(zero, err)
		}
	}
}
