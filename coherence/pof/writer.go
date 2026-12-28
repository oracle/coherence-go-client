/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"unicode/utf8"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

type writer struct {
	codec    *Codec
	unbound  bool
	controls *Codec
	data     []byte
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
	if depth >= maxDepth || len(w.data) >= maxBytes {
		return errLimit
	}
	if err := w.consume(1); err != nil {
		return err
	}
	switch x := v.(type) {
	case nil:
		w.packed(vNull)
	case bool:
		w.packed(tBoolean)
		if x {
			w.packed(1)
		} else {
			w.packed(0)
		}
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
		w.packed(tInt32)
		w.packed(int64(x))
	case int16:
		w.packed(tInt16)
		w.packed(int64(x))
	case int32:
		w.packed(tInt32)
		w.packed(int64(x))
	case BigInteger:
		w.bigInteger(x)
	case int64:
		w.packed(tInt64)
		w.packed(x)
	case float32:
		w.packed(tFloat32)
		w.data = binary.BigEndian.AppendUint32(w.data, math.Float32bits(x))
	case float64:
		w.packed(tFloat64)
		w.data = binary.BigEndian.AppendUint64(w.data, math.Float64bits(x))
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
		w.packed(tString)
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
		w.packed(tOctet)
		w.data = append(w.data, byte(x))
	case Compact:
		id, err := x.tag()
		if err != nil {
			return err
		}
		w.packed(int64(id))
	case UserType:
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
		return w.object(obj, depth)
	case Binary:
		w.packed(tOctetString)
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
		if len(x) > w.remaining {
			return errLimit
		}
		w.packed(tCollection)
		w.packed(int64(len(x)))
		for _, item := range x {
			if err := w.value(item, depth+1); err != nil {
				return err
			}
		}
	case Map:
		if len(x) > w.remaining/2 {
			return errLimit
		}
		w.packed(tMap)
		w.packed(int64(len(x)))
		seen := make(mapKeys, len(x))
		for _, pair := range x {
			start := len(w.data)
			if err := w.value(pair.Key, depth+1); err != nil {
				return err
			}
			if err := seen.add(pair.Key, w.data[start:]); err != nil {
				return err
			}
			if err := w.value(pair.Value, depth+1); err != nil {
				return err
			}
		}
	case ctl.Operand:
		return w.operand(x, depth)
	case ctl.Entries:
		return w.processorEntries(x, depth)
	case ctl.Child:
		return w.control(x.Value, depth)
	case ctl.Keys:
		return w.controlKeys(x, depth)
	case ctl.Array:
		if len(x) > w.remaining {
			return errLimit
		}
		w.packed(tArray)
		w.packed(int64(len(x)))
		for _, item := range x {
			if err := w.value(item, depth+1); err != nil {
				return err
			}
		}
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
		// Records in lists and maps share the enclosing writer's limits
		// and the session registry. Unbound encoding never uses callbacks.
		if w.codec != nil && w.controls == nil {
			if reg, ok := w.codec.byType[reflect.TypeOf(v)]; ok {
				out := Writer{obj: object{typeID: reg.id, version: reg.version}}
				reg.write(&out, v)
				if out.err != nil {
					return out.err
				}
				return w.object(out.obj, depth)
			}
		}
		return fmt.Errorf("%w: %T", ErrUnsupported, v)
	}
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (w *writer) object(x object, depth int) error {
	if x.typeID < 0 || x.version < 0 {
		return errInvalid
	}
	w.packed(int64(x.typeID))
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
