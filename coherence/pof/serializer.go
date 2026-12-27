/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"reflect"
)

// Serializer encodes the externally framed values used by the gRPC proxy.
// Use NewCodec to associate application types with a session.
type Serializer[T any] struct{ codec *Codec }

// NewSerializer creates a typed serializer sharing an immutable codec.
func NewSerializer[T any](codec *Codec) Serializer[T] {
	if codec == nil {
		codec = NewCodec(nil)
	}
	return Serializer[T]{codec: codec}
}

// Format is the serializer name negotiated with the proxy.
func (s Serializer[T]) Format() string { return "pof" }

// Serialize emits exactly one external marker followed by the raw POF root.
func (s Serializer[T]) Serialize(value T) ([]byte, error) {
	if reflect.TypeFor[T]() == reflect.TypeFor[RawValue]() {
		raw := any(value).(RawValue)
		if len(raw.frame) == 0 {
			return nil, errFraming
		}
		return raw.Bytes(), nil
	}
	root, err := s.codec.registeredValue(value)
	if err != nil {
		return nil, err
	}
	return marshalFramedWithCodec(root, s.codec)
}

// registeredValue prepares the portable record without starting a new
// encoder. Document metadata shares its enclosing value's resource limits.
func (c *Codec) registeredValue(value any) (any, error) {
	if c != nil {
		if reg, ok := c.byType[reflect.TypeOf(value)]; ok {
			w := Writer{obj: object{typeID: reg.id, version: reg.version}}
			reg.write(&w, value)
			return w.obj, w.err
		}
	}
	return value, nil
}

// Deserialize treats a missing gRPC field as absent. Unknown portable types
// and newer versions of non-evolvable types fail for typed values. RawValue
// preserves a present frame, including POF null, without a registry lookup.
func (s Serializer[T]) Deserialize(data []byte) (*T, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if reflect.TypeFor[T]() == reflect.TypeFor[RawValue]() {
		raw, err := NewRawValue(data)
		if err != nil {
			return nil, err
		}
		return any(&raw).(*T), nil
	}
	v, err := decodeFramed(data, s.codec)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	if obj, ok := v.(object); ok {
		v, err = s.codec.readObject(obj, reflect.TypeFor[T]())
		if err != nil {
			return nil, err
		}
	}
	result, err := as[T](v)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeserializeResult decodes a server operation result. Both an omitted result
// field and a POF null represent a nil typed result. An explicit RawValue
// keeps any present frame, including null.
func (s Serializer[T]) DeserializeResult(data []byte) (*T, error) {
	if reflect.TypeFor[T]() == reflect.TypeFor[RawValue]() {
		return s.Deserialize(data)
	}
	v, err := s.codec.decodeResult(data)
	if err != nil || v == nil {
		return nil, err
	}
	if items, ok := v.(ResultArray); ok && reflect.TypeFor[T]() == reflect.TypeFor[[]any]() {
		v = []any(items)
	}
	result, err := as[T](v)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Codec) readObject(obj object, want reflect.Type) (any, error) {
	if c == nil {
		return nil, &UnsupportedTypeError{obj.typeID}
	}
	reg, found := c.byID[obj.typeID]
	if !found {
		return nil, &UnsupportedTypeError{obj.typeID}
	}
	if !reg.typ.AssignableTo(want) {
		return nil, fmt.Errorf("%w: type %d is %v, expected %v", errInvalid, obj.typeID, reg.typ, want)
	}
	if obj.version > reg.version && reg.lastIndex < 0 {
		return nil, fmt.Errorf("%w: type %d version %d exceeds registered version %d", ErrUnsupported, obj.typeID, obj.version, reg.version)
	}
	r := Reader{obj: obj}
	v := reg.read(&r)
	if r.err != nil {
		return nil, r.err
	}
	return v, nil
}

func as[T any](v any) (T, error) {
	var zero T
	if v == nil {
		return zero, nil
	}
	if n, ok := v.(compactInt); ok {
		switch reflect.TypeFor[T]() {
		case reflect.TypeFor[int16]():
			v = int16(n)
		case reflect.TypeFor[int64]():
			v = int64(n)
		default:
			v = int32(n)
		}
	}
	if n, ok := v.(int32); ok && reflect.TypeFor[T]() == reflect.TypeFor[int]() {
		v = int(n)
	}
	if result, ok := v.(T); ok {
		return result, nil
	}
	return zero, fmt.Errorf("%w: decoded %T, expected %v", errInvalid, v, reflect.TypeFor[T]())
}
