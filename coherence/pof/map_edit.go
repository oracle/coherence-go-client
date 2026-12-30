/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"fmt"
)

// MapValue selects an existing key in a map by its exact standalone POF
// encoding. A mapped null is present. This does not invoke application
// equality. For nested maps first obtain the map frame with Property.
func (v RawValue) MapValue(key RawValue) (RawValue, bool, error) {
	field, err := v.mapSlot(key)
	if err != nil || !field.present() {
		return RawValue{}, false, err
	}
	return v.slot(field), true, nil
}

// WithMapValue replaces one existing value without re-encoding keys or
// siblings. Uniform values require a matching declared type. Use Encode(nil)
// for a tagged null. No keys are added or removed.
func (v RawValue) WithMapValue(key, replacement RawValue) (RawValue, error) {
	field, err := v.mapSlot(key)
	if err != nil {
		return RawValue{}, err
	}
	if !field.present() {
		return RawValue{}, fmt.Errorf("%w: missing map key", errInvalid)
	}
	return v.replace(field, &replacement, 0)
}

// InsertMapValue appends a new entry in wire order. It rejects existing
// keys. Uniform maps require the exact declared tags on the arguments.
func (v RawValue) InsertMapValue(key, value RawValue) (RawValue, error) {
	layout, err := v.inspectMap(key, true)
	if err != nil {
		return RawValue{}, err
	}
	if layout.field.present() {
		return RawValue{}, fmt.Errorf("%w: key already present", errInvalid)
	}
	data, err := slotBytes(value, layout.field.typ)
	if err != nil {
		return RawValue{}, err
	}
	return v.resizeMap(layout, layout.n+1, layout.key, data)
}

// WithoutMapKey removes the entry with exactly this standalone POF key.
// A missing key leaves the map unchanged. Neither operation infers the
// application-specific Java equality of differently serialized keys.
func (v RawValue) WithoutMapKey(key RawValue) (RawValue, error) {
	layout, err := v.inspectMap(key, true)
	if err != nil {
		return RawValue{}, err
	}
	if !layout.field.present() {
		return v, nil
	}
	return v.resizeMap(layout, layout.n-1, nil, nil)
}

type mapLayout struct {
	field                    propertySpan
	n, count, entries, start int
	key                      []byte
}

func (v RawValue) resizeMap(layout mapLayout, n int, key, value []byte) (RawValue, error) {
	count := appendPacked(nil, int64(n))
	end := layout.field.end
	size := layout.count + len(count) + layout.start - layout.entries + len(key) + len(value) + len(v.frame) - end
	if size > maxBytes+1 {
		return RawValue{}, errLimit
	}
	frame := make([]byte, 0, size)
	frame = append(frame, v.frame[:layout.count]...)
	frame = append(frame, count...)
	frame = append(frame, v.frame[layout.entries:layout.start]...)
	frame = append(frame, key...)
	frame = append(frame, value...)
	frame = append(frame, v.frame[end:]...)
	if _, err := readRoot(frame[1:], nil, true); err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: frame}, nil
}

func (v RawValue) mapSlot(key RawValue) (propertySpan, error) {
	layout, err := v.inspectMap(key, false)
	return layout.field, err
}

func (v RawValue) inspectMap(key RawValue, resize bool) (mapLayout, error) {
	var m mapLayout
	if len(v.frame) < 2 || len(key.frame) < 2 {
		return m, errFraming
	}
	r := reader{data: v.frame[1:], validateOnly: true, budget: budget{remaining: maxItems - 1}}
	tag, err := r.int32()
	if err != nil {
		return m, err
	}
	keyType, valueType, n, err := r.mapHeader(tag)
	if err != nil {
		return m, err
	}
	m.n = n
	m.entries = len(v.frame) - len(r.data)
	m.count = m.entries - len(appendPacked(nil, int64(n)))
	m.start = len(v.frame)
	m.field = propertySpan{start: m.start, end: m.start, typ: valueType}
	m.key, err = slotBytes(key, keyType)
	if err != nil {
		if !resize {
			return m, nil
		} // a different declared type never matches
		return m, err
	}
	var seen mapKeys
	if resize {
		seen = make(mapKeys, n)
	}
	for range n {
		start := r.data
		if _, err := r.element(1, keyType); err != nil {
			return m, err
		}
		data := start[:len(start)-len(r.data)]
		if seen != nil {
			if err := seen.addFrame(data); err != nil {
				return m, err
			}
		}
		offset := len(v.frame) - len(r.data)
		if _, err := r.element(1, valueType); err != nil {
			return m, err
		}
		if bytes.Equal(data, m.key) {
			if m.field.present() {
				return m, fmt.Errorf("%w: ambiguous map key", errInvalid)
			}
			m.start = len(v.frame) - len(start)
			m.field = propertySpan{start: offset, value: offset, end: len(v.frame) - len(r.data), typ: valueType}
		}
	}
	return m, nil
}
