/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/binary"
	"math"
	"unicode/utf8"
)

// A uniform primitive array declares one element type. The payload has no
// per-item tags, including for zero, false and small integers.
func writeArray[T any](w *writer, id int64, items []T, put func(T)) error {
	if err := w.consume(len(items)); err != nil {
		return err
	}
	w.packed(tUniformArray)
	w.packed(id)
	w.packed(int64(len(items)))
	for _, item := range items {
		put(item)
	}
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (w *writer) putBool(v bool) {
	if v {
		w.data = append(w.data, 1)
	} else {
		w.data = append(w.data, 0)
	}
}

// Use the IEEE bits directly, including signed zero and NaN payloads.
func (w *writer) putFloat32(v float32) {
	w.data = binary.BigEndian.AppendUint32(w.data, math.Float32bits(v))
}

func (w *writer) putFloat64(v float64) {
	w.data = binary.BigEndian.AppendUint64(w.data, math.Float64bits(v))
}

// Java char[] stores individual UTF-16 code units, including unpaired
// surrogates. Encoding these as Go runes would replace them with U+FFFD.
func (w *writer) putCharUnit(c uint16) {
	if c >= 0xd800 && c <= 0xdfff {
		w.data = append(w.data, 0xed, 0x80|byte(c>>6)&0x3f, 0x80|byte(c)&0x3f)
		return
	}
	w.data = utf8.AppendRune(w.data, rune(c))
}

func (r *reader) charUnit() (uint16, error) {
	if len(r.data) >= 3 && r.data[0] == 0xed && r.data[1]&0xe0 == 0xa0 && r.data[2]&0xc0 == 0x80 {
		c := 0xd000 | uint16(r.data[1]&0x3f)<<6 | uint16(r.data[2]&0x3f)
		r.data = r.data[3:]
		return c, nil
	}
	if !utf8.FullRune(r.data) {
		return 0, errTruncated
	}
	ch, size := utf8.DecodeRune(r.data)
	if (ch == utf8.RuneError && size == 1) || ch > 0xffff {
		return 0, errInvalid
	}
	r.data = r.data[size:]
	return uint16(ch), nil
}

func (r *reader) array(depth int) (any, error) {
	id, err := r.int32()
	if err != nil {
		return nil, err
	}
	if UniformType(id).objectArray() || id == tFloat128 {
		if !r.supportsDeclaration(id) {
			return nil, &UnsupportedTypeError{id}
		}
		return r.sequence(tUniformArray, UniformType(id), depth)
	}
	switch id {
	case tOctet:
		b, err := r.blob()
		if err != nil || r.validateOnly {
			return nil, err
		}
		return bytes.Clone(b), nil
	case tBoolean:
		return readArray(r, r.boolean)
	case tInt16:
		return readArray(r, func() (int16, error) { n, err := r.packed(16); return int16(n), err })
	case tInt32:
		return readArray(r, r.int32)
	case tInt64:
		return readArray(r, func() (int64, error) { return r.packed(64) })
	case tFloat32:
		return floatArray(r, 4, func(b []byte) float32 { return math.Float32frombits(binary.BigEndian.Uint32(b)) })
	case tFloat64:
		return floatArray(r, 8, func(b []byte) float64 { return math.Float64frombits(binary.BigEndian.Uint64(b)) })
	case tChar:
		return readArray(r, r.charUnit)
	default:
		return nil, &UnsupportedTypeError{id}
	}
}

func (r *reader) boolean() (bool, error) {
	n, err := r.int32()
	if err != nil {
		return false, err
	}
	if n != 0 && n != 1 {
		return false, errInvalid
	}
	return n == 1, nil
}

func readArray[T any](r *reader, next func() (T, error)) (any, error) {
	n, err := r.count(1)
	if err != nil {
		return nil, err
	}
	var values []T
	if !r.validateOnly {
		values = make([]T, n)
	}
	for i := range n {
		v, err := next()
		if err != nil {
			return nil, err
		}
		if values != nil {
			values[i] = v
		}
	}
	return values, nil
}

func floatArray[T float32 | float64](r *reader, width int, decode func([]byte) T) (any, error) {
	n, err := r.count(1)
	if err != nil {
		return nil, err
	}
	data, err := r.take(n * width)
	if err != nil || r.validateOnly {
		return nil, err
	}
	values := make([]T, n)
	for i := range values {
		values[i] = decode(data[i*width:])
	}
	return values, nil
}
