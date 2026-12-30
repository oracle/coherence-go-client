/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math"
)

// Character is one BMP code point excluding UTF-16 surrogates.
// Use []uint16 for a Java char[] containing arbitrary code units.
type Character rune

// ObjectArray is a Java Object[] with individually tagged elements.
// Use []any for a collection.
type ObjectArray []any

// SparseArray stores strictly increasing indexes in [0, Length). A Field
// with a nil value differs from an omitted index. ElementType zero selects
// individually tagged entries, including explicit nulls.
type SparseArray struct {
	Length      int32
	Entries     []Field
	ElementType UniformType
}

// Octet is a single POF byte (0..255), distinct from a byte array.
type Octet byte

// Binary is a Java Binary. Use []byte for a Java byte[].
type Binary []byte

// Map preserves POF entry order and key widths. Keys may be nil, strings,
// booleans, characters, boxed numbers, or Binary. Duplicate wire keys are rejected.
type Map []MapEntry

// MapEntry is one key/value pair in a Map.
type MapEntry struct{ Key, Value any }

// Compact explicitly represents a widthless POF constant. Value may be an
// int32 from -1 through 22, bool, "", empty []any, or float64 infinity/NaN.
// Decode preserves the tag. Compact is never a cache key.
type Compact struct{ Value any }

// UserType is an unbound application record for Encode and Decode. TypeID
// starts at 1000. A typed session still requires a registered Go struct.
type UserType struct {
	TypeID, Version int32
	Fields          []Field
}

// Field is an explicit property, including zero and nil. Indexes must be
// strictly increasing in [0, 2147483646]. Java reserves the next index.
type Field struct {
	Index int32
	Value any
}

// Encode constructs an owned frame from built-in POF values and unbound
// records. No session registry, constructors or application callbacks run.
func Encode(value any) (RawValue, error) {
	w := writer{unbound: true, budget: budget{remaining: maxItems}}
	if err := w.value(value, 0); err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: append([]byte{fmtExt}, w.data...)}, nil
}

// Decode reads an owned frame as data, preserving explicit compact constants
// and unbound application records.
func Decode(frame RawValue) (any, error) {
	if len(frame.frame) == 0 {
		return nil, errFraming
	}
	r := reader{data: frame.frame[1:], unbound: true}
	return r.root()
}

func (r *reader) constant(value any) any {
	if !r.unbound && (r.codec == nil || r.operationResult || r.validateOnly) {
		return value
	}
	if n, ok := value.(compactInt); ok {
		value = int32(n)
	}
	return Compact{Value: value}
}

func (c Compact) tag() (int32, error) {
	switch v := c.Value.(type) {
	case int32:
		if v >= -1 && v <= 22 {
			return vZero - v, nil
		}
	case bool:
		if v {
			return vTrue, nil
		}
		return vFalse, nil
	case string:
		if v == "" {
			return vEmptyString, nil
		}
	case []any:
		if len(v) == 0 {
			return vEmptyCollection, nil
		}
	case float64:
		switch {
		case math.IsInf(v, 1):
			return vPosInfinity, nil
		case math.IsInf(v, -1):
			return vNegInfinity, nil
		case math.IsNaN(v):
			return vNaN, nil
		}
	}
	return 0, fmt.Errorf("%w: invalid compact constant %T", ErrUnsupported, c.Value)
}

// Check the encoded key so int(1) and int32(1) share one identity while
// different boxed widths and signed zero remain distinct.
type mapKeys map[string]struct{}

func (seen mapKeys) add(key any, frame []byte) error {
	switch key.(type) {
	case nil, bool, int, int16, int32, int64, BigInteger, Octet, Character, float32, float64, Binary, string:
	default:
		return fmt.Errorf("%w: expected scalar POF map key", ErrUnsupported)
	}
	return seen.addFrame(frame)
}
func (seen mapKeys) addFrame(frame []byte) error {
	if _, ok := seen[string(frame)]; ok {
		return fmt.Errorf("%w: duplicate POF map key", errInvalid)
	}
	seen[string(frame)] = struct{}{}
	return nil
}

func explicitJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: explicit POF values require a POF session", ErrUnsupported)
}

func (Octet) MarshalJSON() ([]byte, error)    { return explicitJSON() }
func (Binary) MarshalJSON() ([]byte, error)   { return explicitJSON() }
func (Compact) MarshalJSON() ([]byte, error)  { return explicitJSON() }
func (Map) MarshalJSON() ([]byte, error)      { return explicitJSON() }
func (UserType) MarshalJSON() ([]byte, error) { return explicitJSON() }

func (BigInteger) MarshalJSON() ([]byte, error)        { return explicitJSON() }
func (Date) MarshalJSON() ([]byte, error)              { return explicitJSON() }
func (Time) MarshalJSON() ([]byte, error)              { return explicitJSON() }
func (Timestamp) MarshalJSON() ([]byte, error)         { return explicitJSON() }
func (Character) MarshalJSON() ([]byte, error)         { return explicitJSON() }
func (BigDecimal) MarshalJSON() ([]byte, error)        { return explicitJSON() }
func (YearMonthInterval) MarshalJSON() ([]byte, error) { return explicitJSON() }
func (TimeInterval) MarshalJSON() ([]byte, error)      { return explicitJSON() }
func (DayTimeInterval) MarshalJSON() ([]byte, error)   { return explicitJSON() }
func (ObjectArray) MarshalJSON() ([]byte, error)       { return explicitJSON() }
func (SparseArray) MarshalJSON() ([]byte, error)       { return explicitJSON() }
func (UniformCollection) MarshalJSON() ([]byte, error) { return explicitJSON() }
func (UniformArray) MarshalJSON() ([]byte, error)      { return explicitJSON() }
func (UniformMap) MarshalJSON() ([]byte, error)        { return explicitJSON() }
