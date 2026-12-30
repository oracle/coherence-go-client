/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import "fmt"

// UniformType declares the Java type shared by all slots of a container.
// Use UniformType(id) for an application record registered with that ID.
// Zero selects individually tagged values where the container permits it.
type UniformType int32

const (
	UniformBoolean    UniformType = tBoolean
	UniformOctet      UniformType = tOctet
	UniformCharacter  UniformType = tChar
	UniformShort      UniformType = tInt16
	UniformInteger    UniformType = tInt32
	UniformLong       UniformType = tInt64
	UniformBigInteger UniformType = tInt128
	UniformFloat      UniformType = tFloat32
	UniformDouble     UniformType = tFloat64
	UniformString     UniformType = tString
	UniformBinary     UniformType = tOctetString
	UniformDecimal32  UniformType = tDecimal32
	UniformDecimal64  UniformType = tDecimal64
	UniformDecimal128 UniformType = tDecimal128
)

// UniformCollection stores non-null values of one declared type. Use
// []any instead if the collection can contain nulls or mixed types.
type UniformCollection struct {
	ElementType UniformType
	Values      []any
}

// UniformArray is a Java object array of records, decimal values,
// String, BigInteger or Binary. For
// primitive element types use the corresponding Go slice, such as []int32.
type UniformArray struct {
	ElementType UniformType
	Values      []any
}

// UniformMap declares a common key type and optionally a common value
// type. ValueType zero allows tagged values, including nulls and records.
type UniformMap struct {
	KeyType, ValueType UniformType
	Entries            Map
}

func (u UniformType) valid() bool {
	switch u {
	case UniformBoolean, UniformOctet, UniformCharacter, UniformShort, UniformInteger, UniformLong,
		UniformBigInteger, UniformFloat, UniformDouble, UniformString, UniformBinary:
		return true
	}
	return false
}

func (u UniformType) objectArray() bool {
	return u >= 1000 || u.decimal() || u == UniformBigInteger || u == UniformBinary || u == UniformString
}

func (u UniformType) decimal() bool {
	return u == UniformDecimal32 || u == UniformDecimal64 || u == UniformDecimal128
}

// A declaration can appear even without any populated elements. Check
// the codec before binding a value, including for empty containers.
func (u UniformType) supported(codec *Codec, unbound, graph bool) bool {
	if u.valid() {
		return true
	}
	if graph {
		return false
	}
	if u.decimal() {
		return true
	}
	if u < 1000 {
		return false
	}
	if unbound {
		return true
	}
	if codec == nil {
		return false
	}
	_, ok := codec.byID[int32(u)]
	return ok
}

func (w *writer) declaration(u UniformType) error {
	if !u.supported(w.codec, w.unbound, w.identities != nil) {
		return fmt.Errorf("%w: invalid uniform type %d", ErrUnsupported, u)
	}
	w.packed(int64(u))
	return nil
}

func (r *reader) supportsDeclaration(id int32) bool {
	// RawQuad has a fixed opaque payload. Validation never calls a
	// registered reader, even for a record in an unread evolution tail.
	if r.validateOnly && r.identities == nil && id == tFloat128 {
		return true
	}
	return UniformType(id).supported(r.codec, r.validateOnly || r.unbound, r.identities != nil)
}

func (r *reader) declaration() (UniformType, error) {
	id, err := r.int32()
	if err != nil {
		return 0, err
	}
	if !r.supportsDeclaration(id) {
		return 0, &UnsupportedTypeError{id}
	}
	return UniformType(id), nil
}

// The same scalar payload is used with and without the individual tag.
func scalarType(v any) UniformType {
	switch v.(type) {
	case bool:
		return UniformBoolean
	case Octet:
		return UniformOctet
	case Character:
		return UniformCharacter
	case int16:
		return UniformShort
	case int, int32:
		return UniformInteger
	case int64:
		return UniformLong
	case BigInteger:
		return UniformBigInteger
	case float32:
		return UniformFloat
	case float64:
		return UniformDouble
	case string:
		return UniformString
	case Binary:
		return UniformBinary
	}
	return 0
}
