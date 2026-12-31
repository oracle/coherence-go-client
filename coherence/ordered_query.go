/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// QueryLimits bounds materialization for [QueryEntriesOrdered] and
// [QueryEntriesBy]. Both limits must be positive. MaxBytes counts the
// original serialized key and value of each row, including format bytes.
// It does not measure decoded objects, transport buffers or Go overhead.
type QueryLimits struct {
	MaxRows  int
	MaxBytes int
}

// ErrQueryLimit means a complete result would exceed a configured limit.
var ErrQueryLimit = errors.New("ordered query exceeds row or byte limit")

// QueryEntriesOrdered reads one complete filtered result, then orders the
// detached entries locally. A nil predicate matches all entries. A nil
// compare sorts by serialized key. Otherwise compare must define a strict
// weak ordering, handle nil values and treat entries as read-only. Equal
// entries use ascending serialized key order. Comparison runs synchronously
// after successful completion. No partial result is returned on error.
func QueryEntriesOrdered[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, limits QueryLimits, compare func(Entry[K, *V], Entry[K, *V]) int) ([]Entry[K, *V], error) {
	if limits.MaxRows <= 0 || limits.MaxBytes <= 0 || controls.Missing(source) {
		return nil, errors.New("ordered query requires a source and positive row and byte limits")
	}
	bc := source.getBaseClient()
	ctx, cancel := queryContext(ctx, bc.session)
	defer cancel()
	type item struct {
		entry Entry[K, *V]
		key   string
		err   error
	}
	// Both callbacks run serially on the query producer. Keep the wire
	// key for ties rather than reconstructing it from the decoded value.
	var wire string
	admit := func(k, v []byte) error {
		if limits.MaxRows == 0 || len(k) > limits.MaxBytes || len(v) > limits.MaxBytes-len(k) {
			return ErrQueryLimit
		}
		limits.MaxRows--
		limits.MaxBytes -= len(k) + len(v)
		wire = string(k)
		return nil
	}
	row := func(k *K, v *V, err error) item {
		if err != nil {
			return item{err: err}
		}
		return item{entry: Entry[K, *V]{Key: *k, Value: v}, key: wire}
	}
	var staged []item
	for r := range filteredQueryFrames(ctx, bc, pb1.NamedCacheRequestType_QueryEntries, predicate, nil, row, admit) {
		if r.err != nil {
			return nil, r.err
		}
		staged = append(staged, r)
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	slices.SortStableFunc(staged, func(a, b item) int {
		if ctx.Err() != nil {
			return 0
		}
		if compare != nil {
			if n := compare(a.entry, b.entry); n != 0 {
				return n
			}
		}
		return cmp.Compare(a.key, b.key)
	})
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	rows := make([]Entry[K, *V], len(staged))
	for i, r := range staged {
		rows[i] = r.entry
	}
	return rows, nil
}

// QueryEntriesBy orders a complete filtered result locally using a scalar
// key, identity or bounded field path accepted by [extractors.LocalAccessor].
// Strings use Java UTF-16 order. Nulls sort first ascending and last
// descending. Ties use ascending serialized key order in both directions.
func QueryEntriesBy[K comparable, V any, E filters.LocalScalar](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, limits QueryLimits, orderBy extractors.ValueExtractor[any, E], ascending bool) ([]Entry[K, *V], error) {
	read, err := extractors.LocalAccessor[K, V](orderBy)
	if err != nil {
		return nil, err
	}
	return QueryEntriesOrdered(ctx, source, predicate, limits, func(a, b Entry[K, *V]) int {
		if !ascending {
			a, b = b, a
		}
		return compareLocal(read(a.Key, a.Value), read(b.Key, b.Value))
	})
}
