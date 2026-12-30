/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math"
	"reflect"
	"unicode/utf8"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

type writer struct {
	identities map[*UserType]int32
	codec      *Codec
	unbound    bool
	controls   *Codec
	data       []byte
	budget
}

func marshalRaw(value any) ([]byte, error) {
	return marshalRawWithCodec(value, nil)
}

func marshalRawWithCodec(value any, codec *Codec) ([]byte, error) {
	w := writer{codec: codec, budget: budget{remaining: maxItems}}
	if err := w.value(value, 0); err != nil {
		return nil, err
	}
	return w.data, nil
}

func (w *writer) packed(x int64) { w.data = appendPacked(w.data, x) }

func (w *writer) size(n int) error {
	w.packed(int64(n))
	if n > maxBytes-len(w.data) {
		return errLimit
	}
	return nil
}

// int maps to Java Integer on every architecture. Use int64 explicitly
// for Long, including for values that would fit in an Integer.
func (w *writer) value(v any, depth int) error {
	return w.element(v, depth, 0)
}

func (w *writer) element(v any, depth int, declared UniformType) error {
	if depth >= maxDepth || len(w.data) >= maxBytes {
		return errLimit
	}
	if err := w.consume(1); err != nil {
		return err
	}
	// Restrictions and key comparisons carry the same scalar as CRUD.
	switch key := v.(type) {
	case BinaryKey:
		v = Binary(key)
	case FloatKey:
		var err error
		v, err = key.scalar()
		if err != nil {
			return err
		}
	}
	if declared >= 1000 {
		if item, ok := v.(UserType); ok {
			return w.userType(item, depth, declared)
		}
		return w.registered(v, depth, declared)
	}
	if d, ok := v.(BigDecimal); ok {
		if err := w.decimal(d, declared); err != nil {
			return err
		}
		if len(w.data) > maxBytes {
			return errLimit
		}
		return nil
	}
	tag := scalarType(v)
	if declared != 0 {
		if tag != declared {
			return fmt.Errorf("%w: expected uniform type %d, got %T", errInvalid, declared, v)
		}
	} else if tag != 0 {
		w.packed(int64(tag))
	}
	switch x := v.(type) {
	case nil:
		w.packed(vNull)
	case bool:
		w.putBool(x)
	case Character:
		if !utf8.ValidRune(rune(x)) || x > 0xffff {
			return errInvalid
		}
		w.data = utf8.AppendRune(w.data, rune(x))
	case compactInt:
		w.packed(vZero - int64(x))
	case compactBool:
		if x {
			w.packed(vTrue)
		} else {
			w.packed(vFalse)
		}
	case int:
		if x < math.MinInt32 || x > math.MaxInt32 {
			return fmt.Errorf("%w: int exceeds Java Integer", errInvalid)
		}
		w.packed(int64(x))
	case int16:
		w.packed(int64(x))
	case int32:
		w.packed(int64(x))
	case BigInteger:
		w.packedInteger(x.BigInt())
	case int64:
		w.packed(x)
	case float32:
		w.putFloat32(x)
	case float64:
		w.putFloat64(x)
	case YearMonthInterval:
		if !x.valid() {
			return errInvalid
		}
		w.packed(tYearMonthInterval)
		w.packed(int64(x.Years))
		w.packed(int64(x.Months))
	case TimeInterval:
		if err := w.interval(tTimeInterval, 0, x); err != nil {
			return err
		}
	case DayTimeInterval:
		if err := w.interval(tDayTimeInterval, x.Days, TimeInterval{x.Hours, x.Minutes, x.Seconds, x.Nanoseconds}); err != nil {
			return err
		}
	case Date:
		w.packed(tDate)
		if err := w.date(x); err != nil {
			return err
		}
	case Time:
		w.packed(tTime)
		if err := w.time(x); err != nil {
			return err
		}
	case Timestamp:
		w.packed(tTimestamp)
		if err := w.date(x.Date); err != nil {
			return err
		}
		if err := w.time(x.Time); err != nil {
			return err
		}
	case string:
		if err := w.size(len(x)); err != nil {
			return err
		}
		if !utf8.ValidString(x) {
			return fmt.Errorf("%w: invalid UTF-8", errInvalid)
		}
		w.data = append(w.data, x...)
	case Vector:
		return w.vector(x, depth)
	case DocumentChunk:
		return w.document(x, depth)
	case Octet:
		w.data = append(w.data, byte(x))
	case Compact:
		id, err := x.tag()
		if err != nil {
			return err
		}
		w.packed(int64(id))
	case *UserType:
		return w.graphRecord(x, depth)
	case UserType:
		if w.identities != nil {
			return fmt.Errorf("%w: graph records must be pointers", ErrUnsupported)
		}
		return w.userType(x, depth, 0)
	case Binary:
		if err := w.size(len(x)); err != nil {
			return err
		}
		w.data = append(w.data, x...)
	case []byte:
		w.packed(tUniformArray)
		w.packed(tOctet)
		if err := w.size(len(x)); err != nil {
			return err
		}
		w.data = append(w.data, x...)
	case []bool:
		return writeArray(w, tBoolean, x, w.putBool)
	case []int16:
		return writeArray(w, tInt16, x, func(n int16) { w.packed(int64(n)) })
	case []int32:
		return writeArray(w, tInt32, x, func(n int32) { w.packed(int64(n)) })
	case []int64:
		return writeArray(w, tInt64, x, w.packed)
	case []float32:
		return writeArray(w, tFloat32, x, w.putFloat32)
	case []float64:
		return writeArray(w, tFloat64, x, w.putFloat64)
	case []uint16:
		return writeArray(w, tChar, x, w.putCharUnit)
	case []any:
		return writeSequence(w, tCollection, 0, x, depth)
	case ObjectArray:
		return writeSequence(w, tArray, 0, x, depth)
	case UniformCollection:
		return writeSequence(w, tUniformCollection, x.ElementType, x.Values, depth)
	case UniformArray:
		if !x.ElementType.objectArray() {
			return fmt.Errorf("%w: uniform object array type %d", ErrUnsupported, x.ElementType)
		}
		return writeSequence(w, tUniformArray, x.ElementType, x.Values, depth)
	case SparseArray:
		return w.sparse(x, depth)
	case Map:
		return w.mapping(0, 0, x, depth)
	case UniformMap:
		if x.KeyType == 0 {
			return fmt.Errorf("%w: missing uniform key type", errInvalid)
		}
		return w.mapping(x.KeyType, x.ValueType, x.Entries, depth)
	case ctl.Operand:
		return w.operand(x, depth)
	case ctl.Entries:
		return w.processorEntries(x, depth)
	case ctl.Child:
		return w.control(x.Value, depth)
	case ctl.Anchor:
		if w.controls == nil || depth != 1 {
			return fmt.Errorf("%w: KeyAssociatedFilter must be the outermost query filter", ErrUnsupported)
		}
		frame, err := w.controlKey(x.Key)
		if err != nil {
			return err
		}
		return w.appendRoot(frame[1:], depth)
	case ctl.Keys:
		return w.controlKeys(x, depth)
	case ctl.Array:
		return writeSequence(w, tArray, 0, x, depth)
	case ctl.PrimitiveChar:
		switch {
		case x <= 22:
			w.packed(vZero - int64(x))
		case x == 0xffff:
			w.packed(vNegOne)
		default:
			w.packed(tChar)
			w.data = utf8.AppendRune(w.data, rune(x))
		}
	case object:
		return w.object(x, depth)
	default:
		return w.registered(v, depth, 0)
	}
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (w *writer) registered(v any, depth int, declared UniformType) error {
	// Records in lists and maps share the enclosing writer's limits
	// and the session registry. Unbound encoding never uses callbacks.
	if w.codec != nil && w.controls == nil {
		if reg, ok := w.codec.byType[reflect.TypeOf(v)]; ok {
			if declared != 0 && int32(declared) != reg.id {
				return fmt.Errorf("%w: expected uniform record %d, got %d", errInvalid, declared, reg.id)
			}
			if reg.portable != nil {
				return w.portable(reg, reflect.ValueOf(v), depth, declared)
			}
			out := Writer{obj: object{typeID: reg.id, version: reg.version}}
			reg.write(&out, v)
			if out.err != nil {
				return out.err
			}
			return w.record(out.obj, depth, declared)
		}
	}
	return fmt.Errorf("%w: %T", ErrUnsupported, v)
}

func (w *writer) object(x object, depth int) error {
	return w.record(x, depth, 0)
}

func (w *writer) record(x object, depth int, declared UniformType) error {
	if x.typeID < 0 || x.version < 0 {
		return errInvalid
	}
	if declared == 0 {
		w.packed(int64(x.typeID))
	} else if int32(declared) != x.typeID {
		return fmt.Errorf("%w: mismatched uniform record", errInvalid)
	}
	w.packed(int64(x.version))
	prev := int32(-1)
	for _, field := range x.fields {
		if field.index <= prev || field.index == math.MaxInt32 {
			return fmt.Errorf("%w: unordered property", errInvalid)
		}
		w.packed(int64(field.index))
		if err := w.value(field.value, depth+1); err != nil {
			return err
		}
		prev = field.index
	}
	if err := w.consume(x.evolution.items); err != nil {
		return err
	}
	// A record may be written deeper in a collection than when read.
	if depth+x.evolution.depth >= maxDepth || len(x.evolution.raw) >= maxBytes-len(w.data) {
		return errLimit
	}
	w.data = append(w.data, x.evolution.raw...)
	w.packed(-1)
	return nil
}

func (w *writer) userType(x UserType, depth int, declared UniformType) error {
	if !w.unbound || x.TypeID < 1000 {
		return fmt.Errorf("%w: unbound record requires Encode and an application type ID", ErrUnsupported)
	}
	if len(x.Fields) > w.remaining {
		return errLimit
	}
	obj := object{typeID: x.TypeID, version: x.Version, fields: make([]property, len(x.Fields))}
	for i, f := range x.Fields {
		obj.fields[i] = property{f.Index, f.Value}
	}
	return w.record(obj, depth, declared)
}
