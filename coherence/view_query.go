/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"slices"
)

// Select filters one committed local image. The predicate receives a detached
// key and value and runs outside the view lock. A nil value is a stored null.
// A nil predicate returns every row. Results preserve distinct wire keys.
func (c *ContinuousQueryCache[K, V]) Select(match func(K, *V) bool) ([]Entry[K, *V], error) {
	return selectRows(c, c.bc.valueSerializer, match, false)
}

// Select filters the projected values of one committed image locally.
// The predicate receives a detached key and result, including null results.
// A nil predicate returns every row.
func (s *ProjectedQueryCache[K, V, E]) Select(match func(K, *E) bool) ([]Entry[K, *E], error) {
	return selectRows(s.view, s.codec, match, false)
}

func selectRows[K comparable, V, E any](c *ContinuousQueryCache[K, V], codec Serializer[E], match func(K, *E) bool, ordered bool) ([]Entry[K, *E], error) {
	c.mu.Lock()
	if err := c.readErrorLocked(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	frames := make([]Entry[string, string], 0, len(c.image.rows))
	for key, value := range c.image.rows {
		frames = append(frames, Entry[string, string]{Key: key, Value: value})
	}
	c.mu.Unlock()
	if ordered {
		slices.SortFunc(frames, func(a, b Entry[string, string]) int { return cmp.Compare(a.Key, b.Key) })
	}
	rows := make([]Entry[K, *E], 0, len(frames))
	for _, frame := range frames {
		key, err := c.bc.valueKey(frame.Key)
		if err != nil {
			return nil, err
		}
		value, err := codec.Deserialize([]byte(frame.Value))
		if err != nil {
			return nil, err
		}
		if match == nil || match(key, value) {
			rows = append(rows, Entry[K, *E]{Key: key, Value: value})
		}
	}
	return rows, nil
}

// Select filters a detached snapshot of local keys, without loading values.
// A nil predicate returns every key.
func (s *ContinuousKeySet[K, V]) Select(match func(K) bool) ([]K, error) {
	keys, err := s.Snapshot()
	if err != nil || match == nil {
		return keys, err
	}
	return slices.DeleteFunc(keys, func(k K) bool { return !match(k) }), nil
}

// A sorted directory only needs rebuilding when distinct projected values
// change. Adding a key to an existing bucket leaves the directory usable.
type viewRank[E cmp.Ordered] struct {
	value E
	frame string
}

// RangeKeys finds keys in a projected index in ascending Go value order.
// A nil endpoint leaves that side open. The flags control inclusion of
// non-nil lower and upper endpoints respectively. Null projections are
// excluded and can be found with index.Keys(nil). Equal ranks preserve all
// keys, in unspecified tie order. Floats follow cmp.Compare, including NaN.
//
// The first range lookup after a change to the set of distinct projected
// values builds a sorted directory. Later calls use binary search. RangeKeys
// only reads the local generation and never runs application codecs under
// the view lock.
func RangeKeys[K comparable, V any, E cmp.Ordered](index *ViewIndex[K, V, E], lower, upper *E, includeLower, includeUpper bool) ([]K, error) {
	c, i := index.source.view, index.index
	c.mu.Lock()
	if i.err != nil {
		c.mu.Unlock()
		return nil, i.err
	}
	order, ready := i.order.([]viewRank[E])
	var snapshot map[string][]string
	if !ready {
		// Keep the complete snapshot for this call so a concurrent commit
		// cannot force an unbounded retry or mix generations.
		version := i.revision
		snapshot = make(map[string][]string, len(i.rows))
		for value, keys := range i.rows {
			bucket := make([]string, 0, len(keys))
			for key := range keys {
				bucket = append(bucket, key)
			}
			snapshot[value] = bucket
		}
		c.mu.Unlock()
		order = make([]viewRank[E], 0, len(snapshot))
		for frame := range snapshot {
			v, err := index.source.codec.Deserialize([]byte(frame))
			if err != nil {
				return nil, err
			}
			if v != nil {
				order = append(order, viewRank[E]{value: *v, frame: frame})
			}
		}
		slices.SortFunc(order, func(a, b viewRank[E]) int { return cmp.Compare(a.value, b.value) })
		c.mu.Lock()
		if i.err != nil {
			c.mu.Unlock()
			return nil, i.err
		}
		if i.revision == version {
			i.order = order
		}
	}
	var frames []string
	start := 0
	if lower != nil {
		start, _ = slices.BinarySearchFunc(order, *lower, func(rank viewRank[E], bound E) int {
			n := cmp.Compare(rank.value, bound)
			if n == 0 && !includeLower {
				return -1
			}
			return n
		})
	}
	for _, rank := range order[start:] {
		if upper != nil {
			n := cmp.Compare(rank.value, *upper)
			if n > 0 || (n == 0 && !includeUpper) {
				break
			}
		}
		if snapshot != nil {
			frames = append(frames, snapshot[rank.frame]...)
		} else {
			for key := range i.rows[rank.frame] {
				frames = append(frames, key)
			}
		}
	}
	c.mu.Unlock()
	return index.decodeKeys(frames)
}
