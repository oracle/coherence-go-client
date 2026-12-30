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

// BinaryDeltaCompressor operates on complete byte sequences. Only a
// replacement, an extract/append stream or no change can produce a POF
// frame. The empty-binary marker cannot represent a stored POF null.
const (
	deltaDiff    byte = 0xf4
	deltaReplace byte = 0xf5
	deltaExtract byte = 1
	deltaAppend  byte = 2
	deltaEnd     byte = 3
)

func (v RawValue) editable() error {
	if len(v.frame) < 2 {
		return errFraming
	}
	if v.frame[1] == identityMarker {
		return fmt.Errorf("%w: identity graph delta", ErrUnsupported)
	}
	return nil
}

// ExtractDelta describes the change from v to updated in Coherence
// BinaryDeltaCompressor format, including the external POF marker. A nil
// delta denotes no change. It is local data, never a cache operation.
func (v RawValue) ExtractDelta(updated RawValue) ([]byte, error) {
	if err := v.editable(); err != nil {
		return nil, err
	}
	if err := updated.editable(); err != nil {
		return nil, err
	}
	a, b := v.frame, updated.frame
	if bytes.Equal(a, b) {
		return nil, nil
	}
	// Reuse non-overlapping runs at the ends. A compressor may choose
	// different runs and still describe exactly the same result.
	n := min(len(a), len(b))
	front, back := 0, 0
	for front < n && a[front] == b[front] {
		front++
	}
	for back < n-front && a[len(a)-1-back] == b[len(b)-1-back] {
		back++
	}
	delta := []byte{deltaDiff}
	if front != 0 {
		delta = extractBlock(delta, 0, front)
	}
	if middle := b[front : len(b)-back]; len(middle) > 0 {
		delta = appendPacked(append(delta, deltaAppend), int64(len(middle)))
		delta = append(delta, middle...)
	}
	if back != 0 {
		delta = extractBlock(delta, len(a)-back, back)
	}
	delta = append(delta, deltaEnd)
	if len(delta) >= len(b) {
		// An external POF frame starts with 0x15, never a format indicator.
		return bytes.Clone(b), nil
	}
	return delta, nil
}

func extractBlock(delta []byte, offset, length int) []byte {
	delta = appendPacked(append(delta, deltaExtract), int64(offset))
	return appendPacked(delta, int64(length))
}

// ApplyDelta applies a Java-compatible binary delta to this exact base.
// The format contains no base fingerprint. The caller must pair the
// delta with its original value. Results are independently validated.
// Identity graphs and empty binaries are outside the supported subset.
func (v RawValue) ApplyDelta(delta []byte) (RawValue, error) {
	if err := v.editable(); err != nil {
		return RawValue{}, err
	}
	if delta == nil {
		return v, nil
	}
	if len(delta) == 0 {
		return RawValue{}, errTruncated
	}
	if len(delta) > maxBytes+2 {
		return RawValue{}, errLimit
	}
	switch delta[0] {
	case deltaReplace:
		delta = delta[1:]
	case deltaDiff:
		data, err := v.applyBlocks(delta[1:])
		if err != nil {
			return RawValue{}, err
		}
		delta = data
	}
	if len(delta) < 2 || delta[0] != fmtExt {
		return RawValue{}, errFraming
	}
	if delta[1] == identityMarker {
		return RawValue{}, ErrUnsupported
	}
	return NewRawValue(delta)
}

func (v RawValue) applyBlocks(data []byte) ([]byte, error) {
	r := reader{data: data}
	var result []byte
	for count := 0; len(r.data) > 0; count++ {
		op := r.data[0]
		r.data = r.data[1:]
		if op == deltaEnd {
			if len(r.data) != 0 {
				return nil, errInvalid
			}
			return result, nil
		}
		if count >= maxItems {
			return nil, errLimit
		}
		if op != deltaExtract && op != deltaAppend {
			return nil, errInvalid
		}
		var offset int32
		var err error
		if op == deltaExtract {
			offset, err = r.int32()
			if err != nil || offset < 0 || int(offset) > len(v.frame) {
				return nil, errInvalid
			}
		}
		size, err := r.int32()
		if err != nil || size <= 0 {
			return nil, errInvalid
		}
		if int(size) > maxBytes+1-len(result) {
			return nil, errLimit
		}
		if op == deltaExtract {
			src := v.frame[offset:]
			if int(size) > len(src) {
				return nil, errInvalid
			}
			result = append(result, src[:size]...)
		} else {
			if int(size) > len(r.data) {
				return nil, errTruncated
			}
			result = append(result, r.data[:size]...)
			r.data = r.data[size:]
		}
	}
	return nil, errTruncated
}
