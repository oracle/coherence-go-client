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
	"maps"
	"math"
	"slices"
)

const (
	bitVectorID     = 930
	byteVectorID    = 932
	floatVectorID   = 935
	queryResultID   = 936
	documentChunkID = 951
)

// Vector is a Coherence vector usable as a POF value or search operand.
type Vector interface{ isVector() }

// FloatVector holds the finite components of a Java Float32Vector.
type FloatVector []float32

// ByteVector holds signed components of a Java Int8Vector.
// An ordinary []byte remains a POF octet array.
type ByteVector []int8

// BitVector uses Java BitSet byte order, least significant byte first.
// High zero bytes are discarded when converting to and from Java words.
type BitVector []byte

func (FloatVector) isVector() {}
func (ByteVector) isVector()  {}
func (BitVector) isVector()   {}

// DocumentChunk stores text, string-keyed metadata and an optional float embedding.
type DocumentChunk struct {
	Text     string
	Metadata map[string]any
	Vector   FloatVector
}

// QueryResult is one server-ranked similarity match. Key and Value keep
// their decoded POF types, including distinct int32 and int64 keys.
type QueryResult struct {
	Key      any
	Distance float64
	Value    any
}

func vectorJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: vector values require a POF session", ErrUnsupported)
}

// MarshalJSON prevents storing a POF vector as a JSON array.
func (FloatVector) MarshalJSON() ([]byte, error) { return vectorJSON() }

// MarshalJSON prevents storing a POF vector as a JSON array.
func (ByteVector) MarshalJSON() ([]byte, error) { return vectorJSON() }

// MarshalJSON prevents storing a POF vector as a base64 string.
func (BitVector) MarshalJSON() ([]byte, error) { return vectorJSON() }

// MarshalJSON prevents storing a POF document as a JSON object.
func (DocumentChunk) MarshalJSON() ([]byte, error) { return vectorJSON() }

// All three vector types use a uniform octet header at property zero.
// The count is in components (or BitSet words), even for raw Java arrays.
func (w *writer) vector(v Vector, depth int) error {
	if depth+1 >= maxDepth {
		return errLimit
	}
	var id, n, width int
	switch a := v.(type) {
	case FloatVector:
		id, n, width = floatVectorID, len(a), 4
	case ByteVector:
		id, n, width = byteVectorID, len(a), 1
	case BitVector:
		if len(a) > maxItems*8 {
			return errLimit
		}
		a = bytes.TrimRight(a, "\x00")
		id, n, width = bitVectorID, (len(a)+7)/8, 8
		v = a
	default:
		return ErrUnsupported
	}
	if n == 0 && id != bitVectorID {
		return fmt.Errorf("%w: empty vector", ErrUnsupported)
	}
	if err := w.consume(n + 1); err != nil {
		return err
	}
	w.packed(int64(id))
	w.packed(0) // version
	w.packed(0) // property
	w.packed(tUniformArray)
	w.packed(tOctet)
	w.packed(int64(n))
	if n > (maxBytes-len(w.data)-1)/width {
		return errLimit
	}
	switch a := v.(type) {
	case FloatVector:
		for _, x := range a {
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				return fmt.Errorf("%w: non-finite float vector", ErrUnsupported)
			}
			w.data = binary.BigEndian.AppendUint32(w.data, math.Float32bits(x))
		}
	case ByteVector:
		for _, x := range a {
			w.data = append(w.data, byte(x))
		}
	case BitVector:
		for i := 0; i < len(a); i += 8 {
			var word [8]byte
			copy(word[:], a[i:min(i+8, len(a))])
			w.data = binary.BigEndian.AppendUint64(w.data, binary.LittleEndian.Uint64(word[:]))
		}
	}
	w.packed(-1)
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (r *reader) vector(id int32, depth int) (any, error) {
	if depth+1 >= maxDepth {
		return nil, errLimit
	}
	// The raw vector property bypasses reader.value.
	if r.validateOnly {
		r.deepest = max(r.deepest, depth+1)
	}
	if err := r.consume(1); err != nil {
		return nil, err
	}
	for _, want := range []int32{0, 0, tUniformArray, tOctet} {
		got, err := r.int32()
		if err != nil {
			return nil, err
		}
		if got != want {
			return nil, errInvalid
		}
	}
	n, err := r.count(1)
	if err != nil {
		return nil, err
	}
	if n == 0 && id != bitVectorID {
		return nil, errInvalid
	}
	width := 1
	switch id {
	case floatVectorID:
		width = 4
	case bitVectorID:
		width = 8
	}
	data, err := r.take(n * width)
	if err != nil {
		return nil, err
	}
	end, err := r.int32()
	if err != nil {
		return nil, err
	}
	if end != -1 {
		return nil, errInvalid
	}
	switch id {
	case floatVectorID:
		var f FloatVector
		if !r.validateOnly {
			f = make(FloatVector, n)
		}
		for i := range n {
			x := math.Float32frombits(binary.BigEndian.Uint32(data[i*4:]))
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				return nil, errInvalid
			}
			if !r.validateOnly {
				f[i] = x
			}
		}
		return f, nil
	case byteVectorID:
		if r.validateOnly {
			return nil, nil
		}
		b := make(ByteVector, n)
		for i, x := range data {
			b[i] = int8(x)
		}
		return b, nil
	default:
		if r.validateOnly {
			return nil, nil
		}
		b := make(BitVector, len(data))
		for i := 0; i < len(data); i += 8 {
			binary.LittleEndian.PutUint64(b[i:], binary.BigEndian.Uint64(data[i:]))
		}
		return BitVector(bytes.TrimRight(b, "\x00")), nil
	}
}

func (w *writer) document(d DocumentChunk, depth int) error {
	if len(d.Metadata) > w.remaining/2 {
		return errLimit
	}
	metadata := make(Map, 0, len(d.Metadata))
	for _, key := range slices.Sorted(maps.Keys(d.Metadata)) {
		metadata = append(metadata, MapEntry{key, d.Metadata[key]})
	}
	var embedding any
	if d.Vector != nil {
		embedding = d.Vector
	}
	return w.object(object{typeID: documentChunkID, fields: []property{{0, embedding}, {1, d.Text}, {2, metadata}}}, depth)
}

func (r *reader) document(obj object) (DocumentChunk, error) {
	var d DocumentChunk
	f := obj.fields
	if obj.version != 0 || len(f) != 3 || f[0].index != 0 || f[1].index != 1 || f[2].index != 2 {
		return d, errInvalid
	}
	var ok bool
	if f[0].value != nil {
		if d.Vector, ok = f[0].value.(FloatVector); !ok {
			return DocumentChunk{}, errInvalid
		}
	}
	if d.Text, ok = f[1].value.(string); !ok {
		return DocumentChunk{}, errInvalid
	}
	entries, ok := f[2].value.(Map)
	if !ok {
		return DocumentChunk{}, errInvalid
	}
	d.Metadata = make(map[string]any, len(entries))
	for _, e := range entries {
		k, ok := e.Key.(string)
		if _, duplicate := d.Metadata[k]; !ok || duplicate {
			return DocumentChunk{}, errInvalid
		}
		value := e.Value
		if r.operationResult {
			var err error
			value, err = r.codec.resultValue(value)
			if err != nil {
				return DocumentChunk{}, err
			}
		}
		d.Metadata[k] = value
	}
	return d, nil
}

// SimpleQueryResult property 0 identifies a cache entry. Decode it with the
// ordinary key bindings, preserving the enclosing reader's depth and budget.
func (r *reader) queryResultKey(depth int) (any, error) {
	start := r.data
	r.operationResult = false
	key, err := r.value(depth)
	r.operationResult = true
	if err != nil {
		return nil, err
	}
	root := start[:len(start)-len(r.data)]
	key = comparableKey(key)
	if err = NewKeySerializer[any](r.codec).validateRoot(key, root); err != nil {
		return nil, err
	}
	return key, nil
}

func (c *Codec) queryResult(obj object) (QueryResult, error) {
	f := obj.fields
	if obj.version != 0 || (len(f) != 2 && len(f) != 3) || f[0].index != 0 || f[len(f)-1].index != 2 {
		return QueryResult{}, errInvalid
	}
	var distance float64
	if len(f) == 3 {
		switch n := f[1].value.(type) {
		case float64:
			distance = n
		case compactInt:
			distance = float64(n)
		default:
			return QueryResult{}, errInvalid
		}
		if math.IsInf(distance, 0) || math.IsNaN(distance) {
			return QueryResult{}, errInvalid
		}
	}
	value, err := c.resultValue(f[len(f)-1].value)
	if err != nil {
		return QueryResult{}, err
	}
	return QueryResult{Key: f[0].value, Distance: distance, Value: value}, nil
}
