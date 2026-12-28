/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
)

// BinaryKey is the comparable form of a Java Binary key. Its underlying
// string holds arbitrary bytes, without a character encoding.
type BinaryKey string

// FloatKey represents the Java floating-point keys for which native Go
// equality would merge distinct keys or fail to find a key in a map.
// Use ordinary float32 and float64 for all other keys, including +0.
type FloatKey uint8

// Special boxed Float and Double key identities.
const (
	Float32NegativeZero FloatKey = iota + 1
	Float64NegativeZero
	Float32NaN
	Float64NaN
)

func (BinaryKey) MarshalJSON() ([]byte, error) { return explicitJSON() }
func (FloatKey) MarshalJSON() ([]byte, error)  { return explicitJSON() }

func (k FloatKey) scalar() (any, error) {
	switch k {
	case Float32NegativeZero:
		return math.Float32frombits(1 << 31), nil
	case Float64NegativeZero:
		return math.Float64frombits(1 << 63), nil
	case Float32NaN:
		return math.Float32frombits(0x7fc00000), nil
	case Float64NaN:
		return math.Float64frombits(0x7ff8000000000000), nil
	default:
		return nil, fmt.Errorf("%w: invalid FloatKey %d", ErrUnsupported, k)
	}
}

// Only keys get these comparable representations. validateRoot rejects
// any NaN payload that differs from Java's canonical boxed encoding.
func comparableKey(value any) any {
	switch v := value.(type) {
	case Binary:
		return BinaryKey(v)
	case float32:
		if math.IsNaN(float64(v)) {
			return Float32NaN
		}
		if v == 0 && math.Signbit(float64(v)) {
			return Float32NegativeZero
		}
	case float64:
		if math.IsNaN(v) {
			return Float64NaN
		}
		if v == 0 && math.Signbit(v) {
			return Float64NegativeZero
		}
	}
	return value
}

// KeySerializer encodes ordinary cache keys with deferred partition resolution.
// Both proxy versions accept the externally framed key. Integer partition
// decorations belong to the service's internal Binary representation.
type KeySerializer[K comparable] struct {
	values Serializer[K]
}

// NewKeySerializer uses the same immutable registry as the value serializer.
// Fixed-schema key mappings must be deterministic, lossless, and describe
// ordinary Java keys without a custom association or partition strategy.
func NewKeySerializer[K comparable](codec *Codec) KeySerializer[K] {
	return KeySerializer[K]{values: NewSerializer[K](codec)}
}

// Format returns the proxy serializer name.
func (s KeySerializer[K]) Format() string { return "pof" }

// Serialize checks identity before a key can enter an RPC or listener index.
// A Go interface may contain an unhashable value even when K is comparable.
func (s KeySerializer[K]) Serialize(key K) ([]byte, error) {
	if err := s.check(key); err != nil {
		return nil, err
	}
	data, err := s.values.Serialize(key)
	if err != nil || reflect.TypeOf(key).Kind() != reflect.Struct {
		return data, err
	}
	// A custom mapping can omit a field participating in Go equality, or
	// write different bytes when the same key is reconstructed by a reader.
	decoded, err := s.Deserialize(data)
	if err != nil {
		return nil, err
	}
	if *decoded != key {
		return nil, fmt.Errorf("%w: %T key changes on round trip", ErrUnsupported, key)
	}
	return data, nil
}

// Deserialize rejects non-canonical aliases such as a compact integer with
// no boxed width. A returned key must address exactly the same entry on reuse.
func (s KeySerializer[K]) Deserialize(data []byte) (*K, error) {
	if len(data) != 0 && data[0] == 0x0d { // ExternalizableHelper.FMT_IDO
		return nil, fmt.Errorf("%w: integer-decorated key", ErrUnsupported)
	}
	key, err := s.values.deserialize(data, true)
	if err != nil {
		return nil, err
	}
	if key == nil {
		return nil, fmt.Errorf("%w: missing or null key", ErrUnsupported)
	}
	if err = s.validateRoot(*key, data[1:]); err != nil {
		return nil, err
	}
	return key, nil
}

// Embedded keys use the same POF root as standalone keys, without the
// external framing byte. Compare with the original bytes before returning.
func (s KeySerializer[K]) validateRoot(key K, root []byte) error {
	if err := s.check(key); err != nil {
		return err
	}
	canonical, err := marshalRawWithCodec(key, s.values.codec)
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, root) {
		return fmt.Errorf("%w: non-canonical %T key", ErrUnsupported, key)
	}
	return nil
}

func (s KeySerializer[K]) check(key K) error {
	switch any(key).(type) {
	case int:
		// A concrete int handle maps Integer back to int. Mixed handles
		// instead return int32, so accepting both would alias one wire key.
		if reflect.TypeFor[K]() != reflect.TypeFor[int]() {
			return fmt.Errorf("%w: use int32 for an Integer key in an interface", ErrUnsupported)
		}
	case string, bool, Octet, BigInteger, BinaryKey, FloatKey, int16, int32, int64:
		return nil
	case float32, float64:
		if !stableKey(reflect.ValueOf(key)) {
			return fmt.Errorf("%w: invalid floating-point key", ErrUnsupported)
		}
	default:
		if s.values.codec == nil {
			return ErrUnsupported
		}
		reg, ok := s.values.codec.byType[reflect.TypeOf(key)]
		if !ok || reg.lastIndex >= 0 || !stableKey(reflect.ValueOf(key)) {
			return fmt.Errorf("%w: %T is not a stable, fixed-schema key", ErrUnsupported, key)
		}
	}
	return nil
}

// Go pointers compare by address, interface fields can hide unhashable
// values, NaN is not reflexive, and -0 compares equal to +0 in Go but has
// distinct Java key bytes. Reject those shapes even inside portable records.
func stableKey(v reflect.Value) bool {
	switch v.Type() {
	case reflect.TypeFor[Date](), reflect.TypeFor[Time](), reflect.TypeFor[Timestamp](),
		reflect.TypeFor[Character](), reflect.TypeFor[BigDecimal](), reflect.TypeFor[YearMonthInterval](),
		reflect.TypeFor[TimeInterval](), reflect.TypeFor[DayTimeInterval]():
		return false
	case reflect.TypeFor[Octet](), reflect.TypeFor[BigInteger]():
		return true
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !stableKey(v.Field(i)) {
				return false
			}
		}
		return true
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int16, reflect.Int32, reflect.Int64:
		return true
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		return !math.IsNaN(f) && !(f == 0 && math.Signbit(f))
	default:
		return false
	}
}
