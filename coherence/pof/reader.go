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
	"reflect"
	"unicode/utf8"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

type reader struct {
	identities      []*UserType
	data            []byte
	codec           *Codec
	validateOnly    bool
	deepest         int // deepest validated value in the current opaque suffix
	operationResult bool
	reduction       *ctl.Reduction
	unbound         bool
	budget
}

func unmarshalRaw(data []byte) (any, error) {
	return decodeRaw(data, nil)
}

func decodeRaw(data []byte, codec *Codec) (any, error) {
	return readRoot(data, codec, false)
}

// Validation walks lengths, tags, properties and nested values without
// constructing application records. Uniform maps also check key uniqueness.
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
	return r.element(depth, 0)
}

func (r *reader) element(depth int, declared UniformType) (any, error) {
	if depth >= maxDepth {
		return nil, errLimit
	}
	if r.validateOnly {
		r.deepest = max(r.deepest, depth)
	}
	id := int32(declared)
	if declared == 0 {
		var err error
		id, err = r.int32()
		if err != nil {
			return nil, err
		}
	}
	if plan := r.reduction; plan != nil {
		r.reduction = nil
		if plan.Parts != nil {
			if id != tCollection {
				return nil, errInvalid
			}
			return r.resultSequence(depth, plan.Parts)
		}
		if id == tMap {
			return r.resultMapping(depth, plan)
		}
		if id != 17 {
			return nil, errInvalid
		} // NullImplementation.NullMap
	}
	switch id {
	case tIdentity, tReference:
		return r.graphRecord(id, depth)
	case vNull:
		return nil, nil
	case vFalse, vTrue:
		return r.constant(id == vTrue), nil
	case vEmptyString:
		return r.constant(""), nil
	case vEmptyCollection:
		return r.constant([]any{}), nil
	case vPosInfinity:
		return r.constant(math.Inf(1)), nil
	case vNegInfinity:
		return r.constant(math.Inf(-1)), nil
	case vNaN:
		return r.constant(math.NaN()), nil
	case tFloat128:
		// A Java RawQuad is exactly 16 IEEE bytes. Preserve every bit,
		// without inventing a typed Go representation or rounding it.
		if !r.validateOnly || r.identities != nil {
			return nil, &UnsupportedTypeError{id}
		}
		_, err := r.take(16)
		return nil, err
	case tDecimal32, tDecimal64, tDecimal128:
		return r.decimal(id)
	case tBoolean:
		return r.boolean()
	case tInt128:
		n, err := r.int128()
		if err != nil || r.validateOnly {
			return nil, err
		}
		return NewBigInteger(&n)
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
		ch, err := r.charUnit()
		if err != nil {
			return nil, err
		}
		if !utf8.ValidRune(rune(ch)) {
			return nil, errInvalid
		}
		return Character(ch), nil
	case tDate:
		return r.date()
	case tTime:
		return r.time()
	case tTimestamp:
		d, err := r.date()
		if err != nil {
			return nil, err
		}
		t, err := r.time()
		if err != nil {
			return nil, err
		}
		return Timestamp{d, t}, nil
	case tYearMonthInterval, tTimeInterval, tDayTimeInterval:
		return r.interval(id)
	case tSparseArray, tUniformSparseArray:
		return r.sparse(id, depth)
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
	case tOctet:
		b, err := r.take(1)
		if err != nil {
			return nil, err
		}
		return Octet(b[0]), nil
	case tOctetString:
		b, err := r.blob()
		if err != nil {
			return nil, err
		}
		if r.validateOnly {
			return nil, nil
		}
		return Binary(bytes.Clone(b)), nil
	case tUniformArray:
		return r.array(depth)
	case tCollection, tArray:
		return r.sequence(id, 0, depth)
	case tUniformCollection:
		typ, err := r.declaration()
		if err != nil {
			return nil, err
		}
		return r.sequence(id, typ, depth)
	case tMap, tUniformKeysMap, tUniformMap:
		return r.mapping(id, depth)
	}
	if id <= vNegOne && id >= vTwentyTwo {
		return r.constant(compactInt(vZero - id)), nil
	}
	if id < 0 {
		return nil, &UnsupportedTypeError{id}
	}
	if r.identities != nil {
		return nil, fmt.Errorf("%w: record without identity", ErrUnsupported)
	}
	return r.object(id, depth)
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
	var schema *portableSchema
	if r.codec != nil && !r.validateOnly {
		if reg, ok := r.codec.byID[id]; ok && reg.portable != nil {
			schema = reg.portable
		} else if ok && reg.lastIndex >= 0 {
			obj.evolution = Evolution{typeID: id, version: reg.version, lastIndex: reg.lastIndex, dataVersion: version}
		}
	}
	// The inside of an application record always uses its registered
	// schema, even when the record is nested in an operation result.
	result := r.operationResult
	if id >= 1000 {
		r.operationResult = false
	}
	if schema != nil {
		err = r.portableLevels(&obj, schema, depth)
	} else {
		err = r.properties(&obj, depth)
	}
	r.operationResult = result
	if err != nil || r.validateOnly {
		return nil, err
	}
	if id == documentChunkID {
		return r.document(obj)
	}
	if id == queryResultID && r.operationResult {
		return r.codec.queryResult(obj)
	}
	if r.unbound {
		if id < 1000 {
			return nil, &UnsupportedTypeError{id}
		}
		fields := make([]Field, len(obj.fields))
		for i, f := range obj.fields {
			fields[i] = Field{f.index, f.value}
		}
		return UserType{TypeID: id, Version: version, Fields: fields}, nil
	}
	// Root objects are checked against the handle's value type by
	// Deserialize. Heterogeneous nested records have no static target.
	if depth > 0 && r.codec != nil && !r.operationResult {
		return r.codec.readObject(obj, reflect.TypeFor[any]())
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
				obj.evolution.depth = r.deepest - depth
			}
			return nil
		}
		if index <= prev || index == math.MaxInt32 {
			return fmt.Errorf("%w: unordered property", errInvalid)
		}
		if tail == nil && obj.evolution.typeID != 0 && index > obj.evolution.lastIndex {
			tail, remaining = start, r.remaining
			r.deepest = depth
			// Future fields are opaque. Validate their structure without
			// requiring bindings or invoking nested application readers.
			r.validateOnly = true
			defer func() { r.validateOnly = false }()
		}
		if err = r.consume(1); err != nil {
			return err
		}
		var v any
		if obj.typeID == queryResultID && index == 0 && r.operationResult && !r.validateOnly {
			v, err = r.entryKey(depth + 1)
		} else {
			v, err = r.value(depth + 1)
		}
		if err != nil {
			return err
		}
		if tail == nil && !r.validateOnly {
			obj.fields = append(obj.fields, property{index, v})
		}
		prev = index
	}
}
