/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"iter"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

// StreamGetAll lazily reads present entries in unspecified order. A stored
// null yields a nil pointer. Missing keys yield no row. Unlike GetAll, this
// preserves the difference between null and the zero value of V. For queries
// use [StreamEntries] or [PagedEntries]. Break to cancel the request.
func StreamGetAll[K comparable, V any](ctx context.Context, m NamedMap[K, V], keys []K) iter.Seq2[Entry[K, *V], error] {
	return nullableRows(ctx, m, func(ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedEntry[K, *V] {
		return getAllRows(ctx, bc, keys, nullableEntry[K, V])
	})
}

// StreamInvokeAllKeys invokes proc once per selected key on each iteration.
// Nil and empty key slices select nothing. A null result yields a nil pointer,
// while an omitted result has no row. Errors can follow valid rows. Breaking
// cancels local delivery and cannot undo or prevent mutations already sent.
func StreamInvokeAllKeys[K comparable, V, R any](ctx context.Context, m NamedMap[K, V], keys []K, proc processors.Processor) iter.Seq2[Entry[K, *R], error] {
	return nullableRows(ctx, m, func(ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedEntry[K, *R] {
		if len(keys) == 0 {
			return nil
		}
		return invokeAllStream(ctx, bc, nil, keys, proc, nullableEntry[K, R])
	})
}

// StreamInvokeAllFilter has the same delivery and cancellation semantics as
// [StreamInvokeAllKeys] for entries matching predicate. Pass filters.Always()
// to invoke over all entries. Each iteration starts a new invocation.
// A nil filter returns [ErrMissingInvokeFilter]. Use filters.Always() for the whole cache.
func StreamInvokeAllFilter[K comparable, V, R any](ctx context.Context, m NamedMap[K, V], predicate filters.Filter, proc processors.Processor) iter.Seq2[Entry[K, *R], error] {
	return nullableRows(ctx, m, func(ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedEntry[K, *R] {
		return invokeAllStream(ctx, bc, predicate, nil, proc, nullableEntry[K, R])
	})
}

func nullableEntry[K comparable, V any](key *K, value *V, err error) *StreamedEntry[K, *V] {
	return &StreamedEntry[K, *V]{Key: *key, Value: value, Err: err}
}

func nullableRows[K comparable, V, R any](parent context.Context, m NamedMap[K, V], open func(context.Context, *baseClient[K, V]) <-chan *StreamedEntry[K, *R]) iter.Seq2[Entry[K, *R], error] {
	return func(yield func(Entry[K, *R], error) bool) {
		var zero Entry[K, *R]
		bc := m.getBaseClient()
		ctx, cancel := queryContext(parent, bc.session)
		defer cancel()
		if err := context.Cause(ctx); err != nil {
			yield(zero, err)
			return
		}
		rows := open(ctx, bc)
		for rows != nil {
			select {
			case <-ctx.Done():
				yield(zero, context.Cause(ctx))
				return
			case row, ok := <-rows:
				if err := context.Cause(ctx); err != nil {
					yield(zero, err)
					return
				}
				if !ok {
					return
				}
				if row.Err != nil {
					yield(zero, row.Err)
					return
				}
				if !yield(Entry[K, *R]{Key: row.Key, Value: row.Value}, nil) {
					return
				}
			}
		}
	}
}
