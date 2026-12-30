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
)

// IndexBy attaches an independent index to the current full-value image.
// extract receives a detached value (nil for a mapped null) and may return
// nil to index a null. It runs outside the view lock during construction
// and on the view worker for subsequent changes. Keep it deterministic,
// respect cancellation and never wait on that worker. maxBytes charges
// serialized keys and extracted values. A gap, overflow or extraction
// failure retires this index. Rebuild explicitly after recovery. Concurrent
// changes during construction can return ErrViewUnavailable.
func IndexBy[K comparable, V, E any](ctx context.Context, c *ContinuousQueryCache[K, V], extract func(context.Context, *V) (*E, error), maxBytes int) (*ViewIndex[K, V, E], error) {
	if c == nil || extract == nil || maxBytes < 1 {
		return nil, errors.New("IndexBy requires a view, extractor and positive byte limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if err := c.readErrorLocked(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	generation, snapshot := c.active, maps.Clone(c.image.rows)
	c.mu.Unlock()
	codec := sessionSerializer[E](c.bc.session)
	property := &propertyIndex{values: make(map[string]string)}
	property.extract = func(ctx context.Context, frame string) (string, error) {
		value, err := c.bc.valueSerializer.Deserialize([]byte(frame))
		if err != nil {
			return "", err
		}
		result, err := extract(ctx, value)
		if err != nil {
			return "", err
		}
		raw, err := projectionBytes(codec, result)
		return string(raw), err
	}
	idx := &viewIndex{limit: maxBytes, rows: make(map[string]map[string]struct{}), property: property}
	for key, frame := range snapshot {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, err := property.extract(ctx, frame)
		if err != nil {
			return nil, err
		}
		property.size += len(key) + len(value)
		if property.size > maxBytes {
			return nil, ErrViewCapacity
		}
		property.values[key] = value
		idx.insert(key, value)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.active != generation || !maps.Equal(snapshot, c.image.rows) {
		return nil, ErrViewUnavailable
	}
	if err := c.readErrorLocked(); err != nil {
		return nil, err
	}
	if c.indexes == nil {
		c.indexes = make(map[*viewIndex]struct{})
	}
	c.indexes[idx] = struct{}{}
	return &ViewIndex[K, V, E]{source: &ProjectedQueryCache[K, V, E]{view: c, codec: codec}, index: idx}, nil
}

type propertyIndex struct {
	extract func(context.Context, string) (string, error)
	values  map[string]string
	size    int
}

type extractedValue struct {
	frame string
	err   error
}

// stagePropertiesLocked returns with the view lock held. Registrations
// can change while a callback runs, so include newly attached indexes
// before deciding which rows are still clean.
func (g *viewGeneration[K, V]) stagePropertiesLocked(ctx context.Context, stage viewImage, affected map[string]string) map[*viewIndex]map[string]extractedValue {
	c := g.view
	var prepared map[*viewIndex]map[string]extractedValue
	for c.active == g && ctx.Err() == nil {
		var pending []*viewIndex
		for i := range c.indexes {
			if i.property != nil && prepared[i] == nil {
				pending = append(pending, i)
			}
		}
		if len(pending) == 0 {
			break
		}
		if prepared == nil {
			prepared = make(map[*viewIndex]map[string]extractedValue)
		}
		func() {
			c.mu.Unlock()
			defer c.mu.Lock()
			for _, i := range pending {
				prepared[i] = i.prepare(ctx, stage, affected)
			}
		}()
	}
	return prepared
}

func (i *viewIndex) prepare(ctx context.Context, stage viewImage, affected map[string]string) map[string]extractedValue {
	rows := make(map[string]extractedValue)
	remaining := i.limit
	for k := range affected {
		if ctx.Err() != nil {
			break
		}
		if frame, ok := stage.rows[k]; ok {
			v, err := i.property.extract(ctx, frame)
			if err == nil {
				if len(k)+len(v) > remaining {
					v, err = "", ErrViewCapacity
				} else {
					remaining -= len(k) + len(v)
				}
			}
			rows[k] = extractedValue{v, err}
		}
	}
	return rows
}

// Account for the final clean batch, including removal of the old
// projection even when the new value is null.
func (i *viewIndex) applyProperties(affected map[string]string, updates map[string]extractedValue) error {
	p := i.property
	for k := range affected {
		if old, ok := p.values[k]; ok {
			i.remove(k, old)
			delete(p.values, k)
			p.size -= len(k) + len(old)
		}
	}
	for k := range affected {
		if v, ok := updates[k]; ok {
			if v.err != nil {
				return v.err
			}
			p.size += len(k) + len(v.frame)
			if p.size > i.limit {
				return ErrViewCapacity
			}
			p.values[k] = v.frame
			i.insert(k, v.frame)
		}
	}
	return nil
}
