/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

type pageSort func(context.Context, []extend.Pair, bool) error

// Compare only intrinsic values with a known Java order. No registered
// application readers run on the discarded part of the candidate prefix.
func naturalPageSort[V any]() pageSort {
	var v V
	switch any(v).(type) {
	case int16:
		return sortCandidates[int16]
	case int32:
		return sortCandidates[int32]
	case int64:
		return sortCandidates[int64]
	case bool:
		return sortCandidates[bool]
	case string:
		return sortCandidates[string]
	default:
		return nil
	}
}

// Like RemoteNamedCache.entrySet, sort the entire candidate set stably,
// preserving encounter order on ties. A key tie-breaker here would not
// match the order used when storage selected the candidates.
func sortCandidates[V filters.LocalScalar](ctx context.Context, rows []extend.Pair, reverse bool) error {
	type candidate struct {
		row  extend.Pair
		rank *V
	}
	codec := pof.NewSerializer[V](nil)
	values := make([]candidate, len(rows))
	for i, row := range rows {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		v, err := codec.Deserialize(row.Value)
		if err != nil {
			return err
		}
		values[i] = candidate{row, v}
	}
	slices.SortStableFunc(values, func(a, b candidate) int {
		if ctx.Err() != nil {
			return 0
		}
		if reverse {
			return compareLocal(b.rank, a.rank)
		}
		return compareLocal(a.rank, b.rank)
	})
	for i, c := range values {
		rows[i] = c.row
	}
	return context.Cause(ctx)
}

func newExtendPager[K comparable, V, T any](bc *baseClient[K, V], predicate *viewPredicate, order *pageComparator, size int, keysOnly bool, project func(*K, *V) T) (*QueryPager[T], error) {
	spec := extend.PageRequest{Predicate: predicate.frame[1:], Size: size, KeysOnly: keysOnly}
	var sort pageSort
	var reverse bool
	if order != nil {
		sort = naturalPageSort[V]()
		if sort == nil {
			return nil, ErrUnsupportedOperation
		}
		// Match the final frozen POF, including delegate and null policy.
		asc, err := bc.session.encodeControlAs(extractors.Safe[V](true), "comparator")
		if err != nil {
			return nil, err
		}
		desc, err := bc.session.encodeControlAs(extractors.Inverse[V](), "comparator")
		if err != nil {
			return nil, err
		}
		spec.Order = []byte(order.Frozen)
		switch {
		case bytes.Equal(spec.Order, asc[1:]):
		case bytes.Equal(spec.Order, desc[1:]):
			reverse = true
		default:
			return nil, ErrUnsupportedOperation
		}
	}
	pager := &QueryPager[T]{size: size, current: -1}
	pager.native = func(parent context.Context, n int, previous *extend.PageState) ([]T, *extend.PageState, error) {
		if sort != nil && n >= extend.MaxPageRows/size {
			return nil, nil, ErrQueryLimit
		}
		ctx, cancel := queryContext(parent, bc.session)
		defer cancel()
		if err := bc.ensureEntryConnection(ctx); err != nil {
			return nil, nil, err
		}
		request := spec
		request.Number = n
		rows, next, err := bc.extend.Page(ctx, request, previous)
		if err != nil {
			return nil, nil, extendError(err)
		}
		if sort != nil {
			if err = sort(ctx, rows, reverse); err != nil {
				return nil, nil, err
			}
			rows = rows[min(len(rows), n*size):min(len(rows), (n+1)*size)]
		}
		var result []T
		for _, row := range rows {
			if err = context.Cause(ctx); err != nil {
				return nil, nil, err
			}
			if err = next.Check(); err != nil {
				return nil, nil, extendError(err)
			}
			key, err := bc.keySerializer.Deserialize(row.Key)
			if err != nil {
				return nil, nil, err
			}
			if key == nil {
				return nil, nil, errors.New("missing Extend page key")
			}
			var value *V
			if !keysOnly {
				value, err = bc.valueSerializer.Deserialize(row.Value)
				if err != nil {
					return nil, nil, err
				}
			}
			result = append(result, project(key, value))
		}
		if err = context.Cause(ctx); err != nil {
			return nil, nil, err
		}
		if err = next.Check(); err != nil {
			return nil, nil, extendError(err)
		}
		return result, next, nil
	}
	return pager, nil
}
