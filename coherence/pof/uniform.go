/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import "fmt"

// UniformType declares the Java type shared by all slots of a container.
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
)

// UniformCollection stores non-null scalars of one declared type. Use
// []any instead if the collection can contain nulls or mixed types.
type UniformCollection struct {
	ElementType UniformType
	Values      []any
}

// UniformArray is a Java array of String, BigInteger or Binary. For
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
	return u == UniformBigInteger || u == UniformBinary || u == UniformString
}

func (w *writer) declaration(u UniformType) error {
	if !u.valid() {
		return fmt.Errorf("%w: invalid uniform type %d", ErrUnsupported, u)
	}
	w.packed(int64(u))
	return nil
}

// Opaque validation also accepts declarations whose individual payloads
// we can bound but do not expose as typed uniform containers. Application
// records begin at their version. Reference-enabled graphs have a different
// element grammar and must stay on the existing graph path.
func (r *reader) opaqueDeclaration(id int32) bool {
	if !r.validateOnly || r.identities != nil {
		return false
	}
	return id >= 1000 || id == tDecimal32 || id == tDecimal64 || id == tDecimal128 || id == tFloat128
}

func (r *reader) declaration() (UniformType, error) {
	id, err := r.int32()
	if err != nil {
		return 0, err
	}
	if !UniformType(id).valid() && !r.opaqueDeclaration(id) {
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
