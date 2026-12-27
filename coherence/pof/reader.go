/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
)

type reader struct {
	data            []byte
	codec           *Codec
	validateOnly    bool
	operationResult bool
	budget
}

func unmarshalRaw(data []byte) (any, error) {
	return decodeRaw(data, nil)
}

func decodeRaw(data []byte, codec *Codec) (any, error) {
	return readRoot(data, codec, false)
}

// Validation walks lengths, tags, properties and nested values without
// allocating the application data structures or copying opaque payloads.
func readRoot(data []byte, codec *Codec, validateOnly bool) (any, error) {
	r := reader{data: data, codec: codec, validateOnly: validateOnly}
	return r.root()
}

func (r *reader) root() (any, error) {
	if len(r.data) > maxBytes {
		return nil, errLimit
	}
	r.remaining = maxItems - 1
	result, err := r.value(0)
	if err != nil {
		return nil, err
	}
	if len(r.data) != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", errInvalid)
	}
	return result, nil
}

func (r *reader) take(n int) ([]byte, error) {
	if n < 0 {
		return nil, errInvalid
	}
	if n > len(r.data) {
		return nil, errTruncated
	}
	data := r.data[:n]
	r.data = r.data[n:]
	return data, nil
}

func (r *reader) blob() ([]byte, error) {
	n, err := r.int32()
	if err != nil {
		return nil, err
	}
	if n > maxBytes {
		return nil, errLimit
	}
	return r.take(int(n))
}

// Every item consumes at least a byte. Check both physical input and the
// aggregate item budget before allocating even an empty nested container.
func (r *reader) count(perItem int) (int, error) {
	n, err := r.int32()
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, errInvalid
	}
	if int(n) > r.remaining/perItem {
		return 0, errLimit
	}
	if int(n) > len(r.data)/perItem {
		return 0, errTruncated
	}
	// Reserve every slot before descending. Nested declarations cannot
	// spend the same allocation budget again.
	return int(n), r.consume(int(n) * perItem)
}

func (r *reader) value(depth int) (any, error) {
	if depth >= maxDepth {
		return nil, errLimit
	}
	id, err := r.int32()
	if err != nil {
		return nil, err
	}
	switch id {
	case vNull:
		return nil, nil
	case vFalse, vTrue:
		return id == vTrue, nil
	case vEmptyString:
		return "", nil
	case vEmptyCollection:
		return []any{}, nil
	case tDecimal32, tDecimal64, tDecimal128:
		if !r.operationResult {
			return nil, &UnsupportedTypeError{id}
		}
		return r.decimal(id)
	case tBoolean:
		v, err := r.int32()
		if err != nil {
			return nil, err
		}
		if v != 0 && v != 1 {
			return nil, errInvalid
		}
		return v == 1, nil
	case tInt16:
		v, err := r.packed(16)
		return int16(v), err
	case tInt32:
		return r.int32()
	case tInt64:
		return r.packed(64)
	case tFloat32:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		return math.Float32frombits(binary.BigEndian.Uint32(b)), nil
	case tFloat64:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
	case floatVectorID, byteVectorID, bitVectorID:
		return r.vector(id, depth)
	case tChar:
		// Validate embedded control characters in raw and frozen predicates.
		// A Java Character is not a Go int32 application value.
		if !r.validateOnly {
			return nil, &UnsupportedTypeError{id}
		}
		if !utf8.FullRune(r.data) {
			return nil, errTruncated
		}
		ch, size := utf8.DecodeRune(r.data)
		if (ch == utf8.RuneError && size == 1) || ch > 0xffff {
			return nil, errInvalid
		}
		r.data = r.data[size:]
		return nil, nil
	case tString:
		b, err := r.blob()
		if err != nil {
			return nil, err
		}
		if !utf8.Valid(b) {
			return nil, fmt.Errorf("%w: invalid UTF-8", errInvalid)
		}
		if r.validateOnly {
			return nil, nil
		}
		return string(b), nil
	case tOctetString:
		b, err := r.blob()
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			return nil, nil
		}
		return binaryValue(bytes.Clone(b)), nil
	case tUniformArray:
		return r.array()
	case tCollection, tArray:
		if id == tArray && !r.validateOnly && !r.operationResult {
			return nil, &UnsupportedTypeError{id}
		}
		n, err := r.count(1)
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			return nil, r.skipValues(n, depth+1)
		}
		values := make([]any, n)
		for i := range values {
			values[i], err = r.value(depth + 1)
			if err != nil {
				return nil, err
			}
		}
		if id == tArray {
			return ResultArray(values), nil
		}
		return values, nil
	case tMap:
		n, err := r.count(2)
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			return nil, r.skipValues(n*2, depth+1)
		}
		values := make(orderedMap, n)
		for i := range values {
			values[i].key, err = r.value(depth + 1)
			if err != nil {
				return nil, err
			}
			values[i].value, err = r.value(depth + 1)
			if err != nil {
				return nil, err
			}
		}
		return values, nil
	}
	if id <= vNegOne && id >= vTwentyTwo {
		return compactInt(vZero - id), nil
	}
	if id < 0 {
		return nil, &UnsupportedTypeError{id}
	}
	return r.object(id, depth)
}

func (r *reader) skipValues(n, depth int) error {
	for range n {
		if _, err := r.value(depth); err != nil {
			return err
		}
	}
	return nil
}

func (r *reader) array() (any, error) {
	id, err := r.int32()
	if err != nil {
		return nil, err
	}
	switch id {
	case tOctet:
		b, err := r.blob()
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			return nil, nil
		}
		return bytes.Clone(b), nil
	case tInt32:
		n, err := r.count(1)
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			for range n {
				if _, err := r.int32(); err != nil {
					return nil, err
				}
			}
			return nil, nil
		}
		values := make([]int32, n)
		for i := range values {
			values[i], err = r.int32()
			if err != nil {
				return nil, err
			}
		}
		return values, nil
	default:
		return nil, &UnsupportedTypeError{id}
	}
}

func (r *reader) object(id int32, depth int) (any, error) {
	version, err := r.int32()
	if err != nil {
		return nil, err
	}
	if version < 0 {
		return nil, errInvalid
	}
	obj := object{typeID: id, version: version}
	if (depth == 0 || r.operationResult) && r.codec != nil {
		if reg, ok := r.codec.byID[id]; ok && reg.lastIndex >= 0 {
			obj.evolution = Evolution{typeID: id, version: reg.version, lastIndex: reg.lastIndex, dataVersion: version}
		}
	}
	err = r.properties(&obj, depth)
	if err != nil || r.validateOnly {
		return nil, err
	}
	if id == documentChunkID {
		return r.codec.document(obj)
	}
	if id == queryResultID && r.operationResult {
		return r.codec.queryResult(obj)
	}
	return obj, nil
}

func (r *reader) properties(obj *object, depth int) error {
	prev := int32(-1)
	var tail []byte
	var remaining int
	for {
		start := r.data
		index, err := r.int32()
		if err != nil {
			return err
		}
		if index == -1 {
			if tail != nil {
				// Copy validated bytes, excluding the terminator. Do not retain
				// a caller-owned buffer or re-encode unknown representations.
				obj.evolution.raw = string(tail[:len(tail)-len(start)])
				obj.evolution.items = remaining - r.remaining
			}
			return nil
		}
		if index <= prev {
			return fmt.Errorf("%w: unordered property", errInvalid)
		}
		if tail == nil && obj.evolution.typeID != 0 && index > obj.evolution.lastIndex {
			tail, remaining = start, r.remaining
		}
		if err = r.consume(1); err != nil {
			return err
		}
		v, err := r.value(depth + 1)
		if err != nil {
			return err
		}
		if tail == nil && !r.validateOnly {
			obj.fields = append(obj.fields, property{index, v})
		}
		prev = index
	}
}
