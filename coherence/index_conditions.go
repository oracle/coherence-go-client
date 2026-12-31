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
	"unicode/utf16"
)

// IndexByJavaString is IndexBy with the UTF-16 code unit ordering used by
// Java String.compareTo. Equality still uses exact session frames.
func IndexByJavaString[K comparable, V any](ctx context.Context, c *ContinuousQueryCache[K, V], extract func(context.Context, *V) (*string, error), maxBytes int) (*ViewIndex[K, V, string], error) {
	idx, err := IndexBy(ctx, c, extract, maxBytes)
	if err != nil {
		return nil, err
	}
	idx.compare = compareJavaStrings
	return idx, nil
}

func compareJavaStrings(a, b string) int {
	return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
}

// IndexCondition describes a local index range. It remains usable only
// while its index is attached to the same committed view generation.
type IndexCondition[K comparable, V any] struct {
	view  *ContinuousQueryCache[K, V]
	index *viewIndex
	// Capture immutable frames under the shared lock. Finish ranking and
	// sorting after releasing it, so application codecs can reenter the view.
	capture func(map[string]string) func() ([]string, error)
}

// IndexRange copies both optional endpoints. Bounds, nulls and ties follow
// RangeKeys. Use conditions of different property types in SelectIndexed.
func IndexRange[K comparable, V any, E cmp.Ordered](idx *ViewIndex[K, V, E], lower, upper *E, includeLower, includeUpper bool) IndexCondition[K, V] {
	if idx == nil || idx.index == nil || idx.source == nil {
		return IndexCondition[K, V]{}
	}
	compare := idx.compare
	if compare == nil {
		compare = cmp.Compare[E]
	}
	lo, hi := boundCopy(lower), boundCopy(upper)
	window := func(order []viewRank[E]) []viewRank[E] {
		start, end := 0, len(order)
		if lo != nil {
			start, _ = slices.BinarySearchFunc(order, *lo, func(r viewRank[E], v E) int {
				n := compare(r.value, v)
				if n == 0 && !includeLower {
					return -1
				}
				return n
			})
		}
		if hi != nil {
			end, _ = slices.BinarySearchFunc(order, *hi, func(r viewRank[E], v E) int {
				n := compare(r.value, v)
				if n == 0 && includeUpper {
					return -1
				}
				return n
			})
		}
		return order[min(start, end):end]
	}
	return IndexCondition[K, V]{view: idx.source.view, index: idx.index, capture: func(values map[string]string) func() ([]string, error) {
		return captureRange(idx, compare, window, values)
	}}
}

func boundCopy[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// A cold directory needs all buckets. With a warm directory only copy
// buckets in the requested interval. No retries on concurrent commits.
func captureRange[K comparable, V any, E cmp.Ordered](idx *ViewIndex[K, V, E], compare func(E, E) int, window func([]viewRank[E]) []viewRank[E], values map[string]string) func() ([]string, error) {
	c, i := idx.source.view, idx.index
	version := i.revision
	order, ready := i.order.([]viewRank[E])
	buckets := make(map[string][]string)
	copyBucket := func(frame string) {
		keys := i.rows[frame]
		bucket := make([]string, 0, len(keys))
		for key := range keys {
			bucket = append(bucket, key)
			if values != nil {
				values[key] = c.image.rows[key]
			}
		}
		buckets[frame] = bucket
	}
	if ready {
		order = window(order)
		for _, rank := range order {
			copyBucket(rank.frame)
		}
	} else {
		for frame := range i.rows {
			if frame != "" && frame != idx.nullFrame {
				copyBucket(frame)
			}
		}
	}
	return func() ([]string, error) {
		if !ready {
			order = make([]viewRank[E], 0, len(buckets))
			for frame := range buckets {
				v, err := idx.source.codec.Deserialize([]byte(frame))
				if err != nil {
					return nil, err
				}
				if v != nil {
					order = append(order, viewRank[E]{value: *v, frame: frame})
				}
			}
			slices.SortFunc(order, func(a, b viewRank[E]) int { return cmp.Or(compare(a.value, b.value), cmp.Compare(a.frame, b.frame)) })
			c.mu.Lock()
			err := i.err
			if err == nil && i.revision == version {
				i.order = order
			}
			c.mu.Unlock()
			if err != nil {
				return nil, err
			}
			order = window(order)
		}
		var frames []string
		for _, rank := range order {
			keys := buckets[rank.frame]
			slices.Sort(keys)
			frames = append(frames, keys...)
		}
		return frames, nil
	}
}

// SelectIndexed intersects ranges on one full-value view. The first
// condition determines order. All indexes and source entries are captured
// at the same commit. An optional residual predicate runs on detached rows
// outside the view lock. No query or index request is sent to the server.
func SelectIndexed[K comparable, V any](match func(K, *V) bool, conditions ...IndexCondition[K, V]) ([]Entry[K, *V], error) {
	if len(conditions) == 0 || conditions[0].view == nil {
		return nil, errors.New("SelectIndexed requires an index range")
	}
	c := conditions[0].view
	values := make(map[string]string)
	readers := make([]func() ([]string, error), len(conditions))
	c.mu.Lock()
	for n, q := range conditions {
		if q.view != c || q.index == nil || q.index.property == nil {
			c.mu.Unlock()
			return nil, errors.New("SelectIndexed requires property indexes from one view")
		}
		if err := q.index.err; err != nil {
			c.mu.Unlock()
			return nil, err
		}
		if n == 0 {
			readers[n] = q.capture(values)
		} else {
			readers[n] = q.capture(nil)
		}
	}
	c.mu.Unlock()
	frames, err := readers[0]()
	if err != nil {
		return nil, err
	}
	for _, read := range readers[1:] {
		keys, err := read()
		if err != nil {
			return nil, err
		}
		keep := make(map[string]struct{}, len(keys))
		for _, key := range keys {
			keep[key] = struct{}{}
		}
		frames = slices.DeleteFunc(frames, func(k string) bool { _, ok := keep[k]; return !ok })
	}
	rows := make([]Entry[K, *V], 0, len(frames))
	for _, frame := range frames {
		key, err := c.bc.valueKey(frame)
		if err != nil {
			return nil, err
		}
		value, err := c.bc.valueSerializer.Deserialize([]byte(values[frame]))
		if err != nil {
			return nil, err
		}
		if match == nil || match(key, value) {
			rows = append(rows, Entry[K, *V]{Key: key, Value: value})
		}
	}
	return rows, nil
}
