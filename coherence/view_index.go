/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import "errors"

// ViewIndex is a local equality index over one generation of a view.
// It never creates or removes a server index. Use Close when finished.
type ViewIndex[K comparable, V, E any] struct {
	source    *ProjectedQueryCache[K, V, E]
	index     *viewIndex
	compare   func(E, E) int // optional built-in ordering for this handle
	nullFrame string         // source nulls have serialized bytes, projected nulls do not
}

type viewIndex struct {
	rows     map[string]map[string]struct{}
	limit    int
	err      error
	order    any // []viewRank[E] while the distinct buckets are unchanged
	revision uint64
	property *propertyIndex
}

// Index attaches an equality index to the current committed image. maxBytes
// limits the sum of encoded key and projected value lengths per row. A
// later overflow retires just this index. After recovery, build a new index
// for the replacement generation.
func (s *ProjectedQueryCache[K, V, E]) Index(maxBytes int) (*ViewIndex[K, V, E], error) {
	if maxBytes < 1 {
		return nil, errors.New("local index limit must be positive")
	}
	c := s.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.readErrorLocked(); err != nil {
		return nil, err
	}
	if c.image.bytes > maxBytes {
		return nil, ErrViewCapacity
	}
	idx := &viewIndex{limit: maxBytes, rows: make(map[string]map[string]struct{})}
	// Building directly from immutable projection frames avoids running
	// application code under the lock or missing a concurrent commit.
	for k, v := range c.image.rows {
		idx.insert(k, v)
	}
	if c.indexes == nil {
		c.indexes = make(map[*viewIndex]struct{})
	}
	c.indexes[idx] = struct{}{}
	return &ViewIndex[K, V, E]{source: s, index: idx}, nil
}

// Keys returns detached local keys in unspecified order. Pass nil to find
// null projections. Equality uses session-encoded bytes, including POF
// numeric widths. Choose deterministic, canonical projections.
func (i *ViewIndex[K, V, E]) Keys(value *E) ([]K, error) {
	frame, err := projectionBytes(i.source.codec, value)
	if err != nil {
		return nil, err
	}
	c := i.source.view
	c.mu.Lock()
	if i.index.err != nil {
		c.mu.Unlock()
		return nil, i.index.err
	}
	bucketID := string(frame)
	if len(frame) == 0 {
		bucketID = i.nullFrame
	}
	bucket := i.index.rows[bucketID]
	keys := make([]string, 0, len(bucket))
	for k := range bucket {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	return i.decodeKeys(keys)
}

func (i *ViewIndex[K, V, E]) decodeKeys(keys []string) ([]K, error) {
	c := i.source.view
	result := make([]K, len(keys))
	for pos, k := range keys {
		key, err := c.bc.valueKey(k)
		if err != nil {
			return nil, err
		}
		result[pos] = key
	}
	return result, nil
}

// Close drops this local index without closing the view. It is idempotent.
func (i *ViewIndex[K, V, E]) Close() {
	c := i.source.view
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropIndexLocked(i.index, ErrViewClosed)
}

func (i *viewIndex) insert(key, value string) {
	bucket := i.rows[value]
	if bucket == nil {
		bucket = make(map[string]struct{})
		i.rows[value] = bucket
		i.bucketsChanged()
	}
	bucket[key] = struct{}{}
}

func (c *ContinuousQueryCache[K, V]) dropIndexLocked(i *viewIndex, err error) {
	if i.err == nil {
		i.err = err
		i.rows = nil
		if i.property != nil {
			i.property.values = nil
		}
		i.bucketsChanged()
		delete(c.indexes, i)
	}
}

func (c *ContinuousQueryCache[K, V]) dropIndexesLocked(err error) {
	for i := range c.indexes {
		c.dropIndexLocked(i, err)
	}
}

// Called only for the final, clean subset of the staged batch. Check the
// final size once, independent of insertion/deletion iteration order.
func (c *ContinuousQueryCache[K, V]) updateIndexesLocked(size int, stage viewImage, affected map[string]string, prepared map[*viewIndex]map[string]extractedValue) {
	for i := range c.indexes {
		if i.property != nil {
			if err := i.applyProperties(affected, prepared[i]); err != nil {
				c.dropIndexLocked(i, err)
			}
			continue
		}
		if size > i.limit {
			c.dropIndexLocked(i, ErrViewCapacity)
			continue
		}
		for key := range affected {
			old, had := c.image.rows[key]
			value, has := stage.rows[key]
			if had == has && old == value {
				continue
			}
			if had {
				i.remove(key, old)
			}
			if has {
				i.insert(key, value)
			}
		}
	}
}

func (i *viewIndex) bucketsChanged() { i.revision++; i.order = nil }

func (i *viewIndex) remove(key, old string) {
	bucket := i.rows[old]
	delete(bucket, key)
	if len(bucket) == 0 {
		delete(i.rows, old)
		i.bucketsChanged()
	}
}
