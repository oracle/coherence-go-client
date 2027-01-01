/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// StreamEntryPages groups one [StreamEntries] query into independently owned
// pages of at most size entries. Size must be positive. Extend may need several
// transfer requests for the same traversal. Only gRPC accepts OrderBy.
// Pages have no resume token. Break to cancel.
//
// A short final page may precede a terminal error. Cancellation or deadline
// expiry discards a partial page. Stored nulls have nil value pointers.
func StreamEntryPages[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, size int, order ...QueryOrder) iter.Seq2[[]Entry[K, *V], error] {
	return queryPages(ctx, size, StreamEntries(ctx, source, predicate, order...))
}

// StreamKeyPages groups one unordered [StreamKeys] query into pages.
// Size, cancellation and error handling follow [StreamEntryPages].
func StreamKeyPages[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, size int) iter.Seq2[[]K, error] {
	return queryPages(ctx, size, StreamKeys(ctx, source, predicate))
}

// StreamValuePages groups one [StreamValues] query into pages, retaining
// duplicates and nils. Size, order and errors follow [StreamEntryPages].
func StreamValuePages[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, size int, order ...QueryOrder) iter.Seq2[[]*V, error] {
	return queryPages(ctx, size, StreamValues(ctx, source, predicate, order...))
}

func queryPages[T any](ctx context.Context, size int, rows iter.Seq2[T, error]) iter.Seq2[[]T, error] {
	return func(yield func([]T, error) bool) {
		if size <= 0 {
			yield(nil, errors.New("query page size must be positive"))
			return
		}
		// Grow with received rows so a large limit cannot force an allocation
		// before the first result. Never reuse a page held by the caller.
		var page []T
		for row, err := range rows {
			if err != nil {
				if len(page) > 0 && context.Cause(ctx) == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					if !yield(page, nil) {
						return
					}
				}
				yield(nil, err)
				return
			}
			page = append(page, row)
			if len(page) == size {
				if !yield(page, nil) {
					return
				}
				page = nil
			}
		}
		if len(page) > 0 {
			if err := context.Cause(ctx); err != nil {
				yield(nil, err)
				return
			}
			yield(page, nil)
		}
	}
}
