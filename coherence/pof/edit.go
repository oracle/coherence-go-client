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

// Property returns an owned frame for the indexed property of an application
// record. Each index traverses one nested record. An explicit null is present,
// an omitted leaf is absent, and a missing or non-record parent is an error.
// No registry is used. A compact constant retains its original wire form.
func (v RawValue) Property(path ...int32) (RawValue, bool, error) {
	field, err := v.locate(path)
	if err != nil || !field.present() {
		return RawValue{}, false, err
	}
	return RawValue{frame: append([]byte{fmtExt}, v.frame[field.value:field.end]...)}, true, nil
}

// WithProperty returns a new frame with a property inserted or replaced.
// Passing a nil pointer removes the property. To write an explicit null,
// pass the address of the result of Encode(nil). Parent records must exist.
// All other bytes, including type IDs, versions and unknown fields, are
// preserved. The caller is responsible for the schema and property width.
func (v RawValue) WithProperty(replacement *RawValue, path ...int32) (RawValue, error) {
	field, err := v.locate(path)
	if err != nil {
		return RawValue{}, err
	}
	var data []byte
	if replacement != nil {
		if len(replacement.frame) < 2 {
			return RawValue{}, errFraming
		}
		data = replacement.frame[1:]
	} else if !field.present() {
		return v, nil
	}
	var index []byte
	if replacement != nil {
		index = appendPacked(nil, int64(path[len(path)-1]))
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
	if _, err = readRoot(frame[1:], nil, true); err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: frame}, nil
}

// Offsets into the owned frame. A missing field has a single insertion point.
type propertySpan struct{ start, value, end int }

func (f propertySpan) present() bool { return f.end > f.start }

// RawValue constructors already validated the tree. Walk the path once,
// using the regular structural reader to skip siblings without decoding them.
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
	offset := func() int { return len(v.frame) - len(r.data) }
	for depth, want := range path {
		if want < 0 || want == math.MaxInt32 {
			return propertySpan{}, fmt.Errorf("%w: property %d", errInvalid, want)
		}
		id, err := r.int32()
		if err != nil {
			return propertySpan{}, err
		}
		if id < 1000 {
			return propertySpan{}, fmt.Errorf("%w: expected application record at depth %d", ErrUnsupported, depth)
		}
		if _, err = r.int32(); err != nil {
			return propertySpan{}, err
		} // version
		for {
			start := offset()
			index, err := r.int32()
			if err != nil {
				return propertySpan{}, err
			}
			if index < 0 || index > want {
				if depth < len(path)-1 {
					return propertySpan{}, fmt.Errorf("%w: missing parent property %d", errInvalid, want)
				}
				return propertySpan{start, start, start}, nil
			}
			if err = r.consume(1); err != nil {
				return propertySpan{}, err
			}
			if index == want && depth < len(path)-1 {
				break
			}
			value := offset()
			if _, err = r.value(depth + 1); err != nil {
				return propertySpan{}, err
			}
			if index == want {
				return propertySpan{start, value, offset()}, nil
			}
		}
	}
	return propertySpan{}, errInvalid
}
