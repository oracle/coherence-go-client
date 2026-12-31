/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"errors"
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
	return decodeViewRows(c, codec, frames, match)
}

// GetAll returns detached matches from one committed local image, in first
// request order. Duplicate serialized keys coalesce. A mapped null has a nil
// Value and missing keys have no row. It never contacts the backing cache.
func (c *ContinuousQueryCache[K, V]) GetAll(keys []K) ([]Entry[K, *V], error) {
	return localViewRows(c, c.bc.valueSerializer, keys)
}

// GetAll returns resident projections or extracted values with the same
// membership and ordering rules as [ContinuousQueryCache.GetAll]. It does
// not re-run the projection or extract from the source.
func (s *ProjectedQueryCache[K, V, E]) GetAll(keys []K) ([]Entry[K, *E], error) {
	return localViewRows(s.view, s.codec, keys)
}

func localViewRows[K comparable, V, E any](c *ContinuousQueryCache[K, V], codec Serializer[E], keys []K) ([]Entry[K, *E], error) {
	// User codecs can invoke view methods. Only copy frame references under
	// the lock, with all encoding and decoding outside the critical section.
	seen := make(map[string]struct{}, len(keys))
	order := make([]string, 0, len(keys))
	for _, key := range keys {
		raw, err := c.bc.keySerializer.Serialize(key)
		if err != nil {
			return nil, err
		}
		k := string(raw)
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			order = append(order, k)
		}
	}
	c.mu.Lock()
	if err := c.readErrorLocked(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	frames := make([]Entry[string, string], 0, min(len(order), len(c.image.rows)))
	for _, k := range order {
		if value, ok := c.image.rows[k]; ok {
			frames = append(frames, Entry[string, string]{Key: k, Value: value})
		}
	}
	c.mu.Unlock()
	return decodeViewRows(c, codec, frames, nil)
}

func decodeViewRows[K comparable, V, E any](c *ContinuousQueryCache[K, V], codec Serializer[E], frames []Entry[string, string], match func(K, *E) bool) ([]Entry[K, *E], error) {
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

// RangeKeys finds keys in ascending index order (Go order by default).
// IndexByJavaString uses Java string order. A nil endpoint leaves that side
// open. The flags control inclusion of non-nil lower and upper endpoints.
// Null projections are excluded and can be found with index.Keys(nil).
// Equal ranks are ordered by encoded field, then encoded key. Floats follow
// cmp.Compare, including NaN.
//
// The first range lookup after a change to the set of distinct projected
// values builds a sorted directory. Later calls use binary search.
func RangeKeys[K comparable, V any, E cmp.Ordered](index *ViewIndex[K, V, E], lower, upper *E, includeLower, includeUpper bool) ([]K, error) {
	clause := IndexRange(index, lower, upper, includeLower, includeUpper)
	if clause.view == nil {
		return nil, errors.New("RangeKeys requires an index")
	}
	c := clause.view
	c.mu.Lock()
	if err := clause.index.err; err != nil {
		c.mu.Unlock()
		return nil, err
	}
	finish := clause.capture(nil)
	c.mu.Unlock()
	frames, err := finish()
	if err != nil {
		return nil, err
	}
	return index.decodeKeys(frames)
}

// SelectRange returns detached source entries from an IndexBy range,
// with the same ordering and bounds as RangeKeys. match can be nil.
// Both key selection and source values come from one committed image.
func SelectRange[K comparable, V any, E cmp.Ordered](index *ViewIndex[K, V, E], lower, upper *E, includeLower, includeUpper bool, match func(K, *V) bool) ([]Entry[K, *V], error) {
	return SelectIndexed(match, IndexRange(index, lower, upper, includeLower, includeUpper))
}
