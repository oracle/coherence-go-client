/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math"
)

// Property returns one owned frame without using an application registry.
// Each index selects a record property or a zero-based collection, array
// or sparse array element. A hole or omitted leaf is absent. An explicit
// null is present. A uniform element gets its declared type tag back.
// Missing parents, out-of-range positions, maps and references are errors.
func (v RawValue) Property(path ...int32) (RawValue, bool, error) {
	field, err := v.locate(path)
	if err != nil || !field.present() {
		return RawValue{}, false, err
	}
	return v.slot(field), true, nil
}

func (v RawValue) slot(field propertySpan) RawValue {
	frame := []byte{fmtExt}
	if field.typ != 0 {
		frame = appendPacked(frame, int64(field.typ))
	}
	return RawValue{frame: append(frame, v.frame[field.value:field.end]...)}
}

// WithProperty returns a new frame with the selected property or element
// changed. A nil pointer deletes a record property or sparse entry. Dense
// positions can only be replaced. Encode(nil) writes an explicit null in
// a tagged slot. Uniform slots require a matching, non-compact type tag.
// Parent containers must exist. All unrelated bytes, including unknown
// fields, type IDs, versions and counts, are preserved.
func (v RawValue) WithProperty(replacement *RawValue, path ...int32) (RawValue, error) {
	field, err := v.locate(path)
	if err != nil {
		return RawValue{}, err
	}
	return v.replace(field, replacement, path[len(path)-1])
}

// Uniform containers store the declared tag once in the header.
func slotBytes(value RawValue, typ UniformType) ([]byte, error) {
	if len(value.frame) < 2 {
		return nil, errFraming
	}
	if typ == 0 {
		return value.frame[1:], nil
	}
	r := reader{data: value.frame[1:]}
	id, err := r.int32()
	if err != nil || id != int32(typ) {
		return nil, fmt.Errorf("%w: expected uniform element type %d", errInvalid, typ)
	}
	return r.data, nil
}

func (v RawValue) replace(field propertySpan, replacement *RawValue, position int32) (RawValue, error) {
	var data []byte
	if replacement != nil {
		var err error
		data, err = slotBytes(*replacement, field.typ)
		if err != nil {
			return RawValue{}, err
		}
	} else if !field.indexed {
		return RawValue{}, fmt.Errorf("%w: cannot remove a dense element", ErrUnsupported)
	} else if !field.present() {
		return v, nil
	}
	var index []byte
	if replacement != nil && field.indexed {
		index = appendPacked(nil, int64(position))
	}
	n := len(v.frame) - (field.end - field.start) + len(index) + len(data)
	if n > maxBytes+1 {
		return RawValue{}, errLimit
	}
	frame := make([]byte, 0, n)
	frame = append(frame, v.frame[:field.start]...)
	frame = append(frame, index...)
	frame = append(frame, data...)
	frame = append(frame, v.frame[field.end:]...)
	// A valid property frame and a valid containing record can exceed the
	// depth or item budget when combined. Validate the full result once.
	if _, err := readRoot(frame[1:], nil, true); err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: frame}, nil
}

// Offsets into the owned frame. Only indexed slots have an explicit
// position prefix. A missing slot has a single insertion point.
type propertySpan struct {
	start, value, end int
	typ               UniformType
	indexed           bool
}

func (f propertySpan) present() bool { return f.end > f.start }

// Walk the validated source once, skipping siblings without decoding them.
func (v RawValue) locate(path []int32) (propertySpan, error) {
	if len(v.frame) < 2 {
		return propertySpan{}, errFraming
	}
	if len(path) == 0 {
		return propertySpan{}, fmt.Errorf("%w: empty property path", errInvalid)
	}
	if len(path) >= maxDepth {
		return propertySpan{}, errLimit
	}
	r := reader{data: v.frame[1:], validateOnly: true, budget: budget{remaining: maxItems - 1}}
	var parent UniformType
	for depth, want := range path {
		if want < 0 || want == math.MaxInt32 {
			return propertySpan{}, fmt.Errorf("%w: property %d", errInvalid, want)
		}
		field, found, err := r.findSlot(len(v.frame), want, depth, parent)
		if err != nil {
			return propertySpan{}, err
		}
		if depth == len(path)-1 {
			if found {
				if _, err = r.element(depth+1, field.typ); err != nil {
					return propertySpan{}, err
				}
				field.end = len(v.frame) - len(r.data)
			}
			return field, nil
		}
		if !found {
			return propertySpan{}, fmt.Errorf("%w: missing parent property %d", errInvalid, want)
		}
		// Uniform records omit the tag, so the next word is the version.
		parent = field.typ
		if parent < 0 {
			return propertySpan{}, fmt.Errorf("%w: cannot descend through a uniform scalar", ErrUnsupported)
		}
	}
	return propertySpan{}, errInvalid
}

// findSlot stops before the selected payload. Sparse containers reserve
// their logical length once, whereas records charge each encoded property.
func (r *reader) findSlot(size int, want int32, depth int, parent UniformType) (propertySpan, bool, error) {
	var field propertySpan
	var err error
	id := int32(parent)
	if parent == 0 {
		id, err = r.int32()
		if err != nil {
			return field, false, err
		}
	}
	switch id {
	case tUniformCollection, tUniformSparseArray, tUniformArray:
		field.typ, err = r.declaration()
		if err != nil {
			return field, false, err
		}
	case tArray, tCollection, tSparseArray:
	default:
		if id < 1000 {
			return field, false, fmt.Errorf("%w: cannot index type %d at depth %d", ErrUnsupported, id, depth)
		}
	}
	// The word after the tag and optional declaration is the version
	// for an application record, or the length for a sequence.
	n, err := r.int32()
	if err != nil {
		return field, false, err
	}
	record := id >= 1000
	field.indexed = record || id == tSparseArray || id == tUniformSparseArray
	if !record {
		if want >= n {
			return field, false, fmt.Errorf("%w: position %d outside length %d", errInvalid, want, n)
		}
		if id == tUniformArray && field.typ == UniformOctet {
			// byte[] is a byte-bounded blob, not an item-bounded list.
			if _, err = r.take(int(want)); err != nil {
				return field, false, err
			}
			field.start = size - len(r.data)
			field.value = field.start
			return field, true, nil
		}
		if err = r.consume(int(n)); err != nil {
			return field, false, err
		}
	}
	for i := int32(0); ; i++ {
		field.start = size - len(r.data)
		index := i
		if field.indexed {
			index, err = r.int32()
			if err != nil {
				return field, false, err
			}
			if index < 0 || index > want {
				field.value, field.end = field.start, field.start
				return field, false, nil
			}
			if record {
				if err = r.consume(1); err != nil {
					return field, false, err
				}
			}
		}
		if index == want {
			field.value = size - len(r.data)
			return field, true, nil
		}
		// char[] permits lone UTF-16 units. Skip them as Java does.
		// A selected element must still be a valid standalone Character.
		if id == tUniformArray && field.typ == UniformCharacter {
			_, err = r.charUnit()
		} else {
			_, err = r.element(depth+1, field.typ)
		}
		if err != nil {
			return field, false, err
		}
	}
}
