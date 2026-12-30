/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"iter"
	"slices"
)

// ChangesForKey follows Changes for one serialized key. The subscription
// starts when iteration begins and other keys do not consume its budget.
func (c *ContinuousQueryCache[K, V]) ChangesForKey(ctx context.Context, key K, maxPending, maxBytes int) iter.Seq2[ViewChange[K, V], error] {
	return watchView(ctx, c, c.bc.valueSerializer, maxPending, maxBytes, &key, nil)
}

// ChangesForKey follows one key in the projected image.
func (s *ProjectedQueryCache[K, V, E]) ChangesForKey(ctx context.Context, key K, maxPending, maxBytes int) iter.Seq2[ViewChange[K, E], error] {
	return watchView(ctx, s.view, s.codec, maxPending, maxBytes, &key, nil)
}

// ChangesForKey follows one key's membership without loading values.
func (s *ContinuousKeySet[K, V]) ChangesForKey(ctx context.Context, key K, maxPending, maxBytes int) iter.Seq2[ViewChange[K, struct{}], error] {
	return watchView[K, V, struct{}](ctx, s.view, nil, maxPending, maxBytes, &key, nil)
}

// ChangesWhere follows Changes with a local predicate over detached rows.
// Crossing its boundary produces an insert or delete. A present null is
// passed as nil. The predicate should be deterministic and runs in the
// consumer, so limits apply to queued source changes before filtering.
// A nil predicate accepts every row.
func (c *ContinuousQueryCache[K, V]) ChangesWhere(ctx context.Context, match func(K, *V) bool, maxPending, maxBytes int) iter.Seq2[ViewChange[K, V], error] {
	return watchView(ctx, c, c.bc.valueSerializer, maxPending, maxBytes, nil, match)
}

// ChangesWhere applies the local predicate to the projected values.
func (s *ProjectedQueryCache[K, V, E]) ChangesWhere(ctx context.Context, match func(K, *E) bool, maxPending, maxBytes int) iter.Seq2[ViewChange[K, E], error] {
	return watchView(ctx, s.view, s.codec, maxPending, maxBytes, nil, match)
}

// ChangesWhere filters membership by key without loading values.
func (s *ContinuousKeySet[K, V]) ChangesWhere(ctx context.Context, match func(K) bool, maxPending, maxBytes int) iter.Seq2[ViewChange[K, struct{}], error] {
	return watchView(ctx, s.view, nil, maxPending, maxBytes, nil, func(k K, _ *struct{}) bool { return match == nil || match(k) })
}

// Decode separately from delivery. A callback may mutate its arguments,
// and it must never run under the view's publication lock.
func selectNotice[K comparable, E any](n viewNotice, decode func(string) (K, error), codec Serializer[E], match func(K, *E) (bool, error)) (viewNotice, bool, error) {
	test := func(frame string) (bool, error) {
		k, err := decode(n.key)
		if err != nil {
			return false, err
		}
		var v *E
		if frame != "" {
			v, err = codec.Deserialize([]byte(frame))
			if err != nil {
				return false, err
			}
		}
		return match(k, v)
	}
	var before, after bool
	var err error
	if n.kind != ViewInsert {
		before, err = test(n.old)
	}
	if err == nil && n.kind != ViewDelete {
		after, err = test(n.new)
	}
	if err != nil {
		return n, false, err
	}
	switch {
	case before && after:
		n.kind = ViewUpdate
	case before:
		n.kind = ViewDelete
		n.new = ""
	case after:
		n.kind = ViewInsert
		n.old = ""
	default:
		return n, false, nil
	}
	return n, true, nil
}

// Index attaches a generation-bound local index on complete source values.
// It has the same budget and lifetime rules as [ProjectedQueryCache.Index].
func (c *ContinuousQueryCache[K, V]) Index(maxBytes int) (*ViewIndex[K, V, V], error) {
	source := ProjectedQueryCache[K, V, V]{view: c, codec: c.bc.valueSerializer}
	null, err := NewSerializer[any](c.bc.valueSerializer.Format()).Serialize(nil)
	if err != nil {
		return nil, err
	}
	index, err := source.Index(maxBytes)
	if err == nil {
		index.nullFrame = string(null)
	}
	return index, err
}

// SelectOrdered filters one detached image and orders it using compare,
// breaking ties in serialized-key order. A nil compare orders by key alone.
// Callbacks run locally and must treat the detached rows as read-only.
func (c *ContinuousQueryCache[K, V]) SelectOrdered(match func(K, *V) bool, compare func(Entry[K, *V], Entry[K, *V]) int) ([]Entry[K, *V], error) {
	return orderedRows(c, c.bc.valueSerializer, match, compare)
}

// SelectOrdered orders detached projected rows with serialized-key ties.
func (s *ProjectedQueryCache[K, V, E]) SelectOrdered(match func(K, *E) bool, compare func(Entry[K, *E], Entry[K, *E]) int) ([]Entry[K, *E], error) {
	return orderedRows(s.view, s.codec, match, compare)
}

func orderedRows[K comparable, V, E any](c *ContinuousQueryCache[K, V], codec Serializer[E], match func(K, *E) bool, compare func(Entry[K, *E], Entry[K, *E]) int) ([]Entry[K, *E], error) {
	rows, err := selectRows(c, codec, match, true)
	if err == nil && compare != nil {
		slices.SortStableFunc(rows, compare)
	}
	return rows, err
}
