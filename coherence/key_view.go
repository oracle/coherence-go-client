/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// ContinuousKeySet is a read-only, asynchronously maintained local set.
// Only serialized keys count towards its resident byte limit. Reads are
// unavailable while the view is recovering. Call Close when finished.
type ContinuousKeySet[K comparable, V any] struct {
	view *ContinuousQueryCache[K, V]
}

// NewContinuousKeySet subscribes with lite listeners and loads matching
// keys. Extend uses key-only image scans. During restricted repairs it
// checks membership from entries and discards the serialized values.
// The predicate and options match [NewContinuousQueryCache]. The caller
// owns the source.
func NewContinuousKeySet[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*ContinuousKeySet[K, V], error) {
	view, err := newContinuousQueryCache(ctx, source, predicate, viewMode{keysOnly: true}, options...)
	if err != nil {
		return nil, err
	}
	return &ContinuousKeySet[K, V]{view: view}, nil
}

// ContainsKey checks local membership without a backing cache read.
func (s *ContinuousKeySet[K, V]) ContainsKey(key K) (bool, error) { return s.view.ContainsKey(key) }

// Size reports the number of locally visible keys.
func (s *ContinuousKeySet[K, V]) Size() (int, error) { return s.view.Size() }

// Snapshot returns a detached, unordered slice of the committed keys.
// A slice preserves distinct wire keys even when Go compares them equal.
func (s *ContinuousKeySet[K, V]) Snapshot() ([]K, error) {
	c := s.view
	c.mu.Lock()
	if err := c.readErrorLocked(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	frames := make([]string, 0, len(c.image.rows))
	for k := range c.image.rows {
		frames = append(frames, k)
	}
	c.mu.Unlock()
	out := make([]K, len(frames))
	for i, frame := range frames {
		k, err := c.bc.valueKey(frame)
		if err != nil {
			return nil, err
		}
		out[i] = k
	}
	return out, nil
}

// Status reports the current generation and local counts.
func (s *ContinuousKeySet[K, V]) Status() ViewStatus { return s.view.Status() }

// WaitReady waits for a complete local set or a terminal error.
func (s *ContinuousKeySet[K, V]) WaitReady(ctx context.Context) error { return s.view.WaitReady(ctx) }

// Close stops this view and releases its subscriptions. It is idempotent.
func (s *ContinuousKeySet[K, V]) Close() { s.view.Close() }
