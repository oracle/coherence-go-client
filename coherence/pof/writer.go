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
	"unicode/utf8"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

type writer struct {
	codec    *Codec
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
	case int64:
		w.packed(tInt64)
		w.packed(x)
	case float32:
		w.packed(tFloat32)
		w.data = binary.BigEndian.AppendUint32(w.data, math.Float32bits(x))
	case float64:
		w.packed(tFloat64)
		w.data = binary.BigEndian.AppendUint64(w.data, math.Float64bits(x))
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
	case binaryValue:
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
	case []int32:
		if err := w.consume(len(x)); err != nil {
			return err
		}
		w.packed(tUniformArray)
		w.packed(tInt32)
		w.packed(int64(len(x)))
		for _, n := range x {
			w.packed(int64(n))
		}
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
	case orderedMap:
		if len(x) > w.remaining/2 {
			return errLimit
		}
		w.packed(tMap)
		w.packed(int64(len(x)))
		for _, pair := range x {
			if err := w.value(pair.key, depth+1); err != nil {
				return err
			}
			if err := w.value(pair.value, depth+1); err != nil {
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
		if field.index <= prev {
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
	if len(x.evolution.raw) >= maxBytes-len(w.data) {
		return errLimit
	}
	w.data = append(w.data, x.evolution.raw...)
	w.packed(-1)
	return nil
}
