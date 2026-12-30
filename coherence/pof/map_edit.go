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

func (v RawValue) mapSlot(key RawValue) (propertySpan, error) {
	var field propertySpan
	if len(v.frame) < 2 || len(key.frame) < 2 {
		return field, errFraming
	}
	r := reader{data: v.frame[1:], validateOnly: true, budget: budget{remaining: maxItems - 1}}
	tag, err := r.int32()
	if err != nil {
		return field, err
	}
	keyType, valueType, n, err := r.mapHeader(tag)
	if err != nil {
		return field, err
	}
	want := key.frame[1:]
	if keyType != 0 {
		k := reader{data: want}
		id, err := k.int32()
		if err != nil || id != int32(keyType) {
			return field, nil
		}
		want = k.data
	}
	// Fully scan the already validated frame. A repeated match in a tagged
	// map is ambiguous even if the first occurrence has a usable value.
	for range n {
		start := r.data
		if _, err := r.element(1, keyType); err != nil {
			return propertySpan{}, err
		}
		matches := bytes.Equal(start[:len(start)-len(r.data)], want)
		offset := len(v.frame) - len(r.data)
		if _, err := r.element(1, valueType); err != nil {
			return propertySpan{}, err
		}
		if matches {
			if field.present() {
				return propertySpan{}, fmt.Errorf("%w: ambiguous map key", errInvalid)
			}
			field = propertySpan{start: offset, value: offset, end: len(v.frame) - len(r.data), typ: valueType}
		}
	}
	return field, nil
}
