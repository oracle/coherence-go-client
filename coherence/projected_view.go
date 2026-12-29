/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"maps"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// ProjectedQueryCache is a read-only continuous view of locally projected
// values. The server applies the predicate to the original entries. Scans,
// repairs and full events still transfer the source values.
type ProjectedQueryCache[K comparable, V, E any] struct {
	view  *ContinuousQueryCache[K, V]
	codec Serializer[E]
}

// NewProjectedQueryCache returns a reconciled view. The resident byte limit
// applies to serialized keys and projections. A nil projection retains the
// key without any value bytes. Non-nil results must round trip through the
// session serializer. See [NewContinuousQueryCache] for lifecycle semantics.
//
// project runs serially on the view worker, including during verification
// and recovery. It must be deterministic, honor context cancellation and
// never wait for this view to close or become ready. The input can be nil
// for a stored null. A projection error aborts the entire batch.
func NewProjectedQueryCache[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, project func(context.Context, *V) (*E, error), options ...ViewOption) (*ProjectedQueryCache[K, V, E], error) {
	if source == nil || project == nil {
		return nil, errors.New("a projected view requires a source and projection")
	}
	bc := source.getBaseClient()
	codec := sessionSerializer[E](bc.session)
	mode := viewMode{project: func(ctx context.Context, raw []byte) ([]byte, error) {
		if len(raw) == 0 {
			return nil, errors.New("missing projection input")
		}
		value, err := bc.valueSerializer.Deserialize(raw)
		if err != nil {
			return nil, err
		}
		result, err := project(ctx, value)
		if err != nil {
			return nil, err
		}
		return projectionBytes(codec, result)
	}}
	view, err := newContinuousQueryCache(ctx, source, predicate, mode, options...)
	if err != nil {
		return nil, err
	}
	return &ProjectedQueryCache[K, V, E]{view: view, codec: codec}, nil
}

// Get returns a detached result and a membership flag. A nil value with
// present true is a matching entry with a null projection.
func (s *ProjectedQueryCache[K, V, E]) Get(key K) (*E, bool, error) {
	frame, found, err := s.view.lookup(key)
	if err != nil || !found {
		return nil, false, err
	}
	value, err := s.codec.Deserialize([]byte(frame))
	return value, err == nil, err
}

// Snapshot returns one detached image. A slice keeps distinct wire keys
// separate even when they compare equal in Go.
func (s *ProjectedQueryCache[K, V, E]) Snapshot() ([]Entry[K, *E], error) {
	c := s.view
	c.mu.Lock()
	err := c.readErrorLocked()
	rows := maps.Clone(c.image.rows)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	result := make([]Entry[K, *E], 0, len(rows))
	for k, v := range rows {
		key, err := c.bc.valueKey(k)
		if err != nil {
			return nil, err
		}
		value, err := s.codec.Deserialize([]byte(v))
		if err != nil {
			return nil, err
		}
		result = append(result, Entry[K, *E]{Key: key, Value: value})
	}
	return result, nil
}

// ContainsKey checks local membership, including null projections.
func (s *ProjectedQueryCache[K, V, E]) ContainsKey(key K) (bool, error) {
	return s.view.ContainsKey(key)
}

// Size reports the number of matching entries.
func (s *ProjectedQueryCache[K, V, E]) Size() (int, error) { return s.view.Size() }

// Status reports the current generation and resident projection size.
func (s *ProjectedQueryCache[K, V, E]) Status() ViewStatus { return s.view.Status() }

// WaitReady waits for a reconciled view or terminal error.
func (s *ProjectedQueryCache[K, V, E]) WaitReady(ctx context.Context) error {
	return s.view.WaitReady(ctx)
}

// Close stops only this view. It is idempotent.
func (s *ProjectedQueryCache[K, V, E]) Close() { s.view.Close() }

// Validate both inserts and lookups through the same serializer. Collapse
// typed values that decode to null into the nil projection slot.
func projectionBytes[E any](codec Serializer[E], result *E) ([]byte, error) {
	if result == nil {
		return nil, nil
	}
	data, err := codec.Serialize(*result)
	if err != nil {
		return nil, err
	}
	decoded, err := codec.Deserialize(data)
	if err != nil || decoded == nil {
		return nil, err
	}
	return data, nil
}
