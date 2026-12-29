/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"sync"
)

// Registry associates application types with explicit Java POF identifiers.
// A zero Registry is ready for registration. Sessions snapshot its contents.
type Registry struct {
	mu     sync.RWMutex
	byID   map[int32]registration
	byType map[reflect.Type]registration
}

type registration struct {
	portable    *portableSchema
	id, version int32
	versionable bool
	typ         reflect.Type
	lastIndex   int32 // -1 for non-evolvable types
	write       func(*Writer, any)
	read        func(*Reader) any
}

// Register maps a Go struct to a portable type. The application owns the type
// ID, version and property indexes. Use int32 for Integer and int64 for Long.
func Register[T any](registry *Registry, id, version int32, write func(*Writer, T), read func(*Reader) T) error {
	return register(registry, id, version, -1, false, write, read)
}

// RegisterVersionable registers a portable type whose Java implementation
// implements com.tangosol.util.Versionable. Its application version indicator
// is a property of the value, independent of the POF schema version.
func RegisterVersionable[T any](registry *Registry, id, version int32, write func(*Writer, T), read func(*Reader) T) error {
	return register(registry, id, version, -1, true, write, read)
}

func register[T any](registry *Registry, id, version, lastIndex int32, versionable bool, write func(*Writer, T), read func(*Reader) T) error {
	typ := reflect.TypeFor[T]()
	builtin := typ == reflect.TypeFor[PortableState]() || typ == reflect.TypeFor[RawValue]() || typ == reflect.TypeFor[DocumentChunk]() || typ == reflect.TypeFor[QueryResult]() ||
		typ == reflect.TypeFor[Compact]() || typ == reflect.TypeFor[UserType]() ||
		typ == reflect.TypeFor[BigInteger]() || typ == reflect.TypeFor[Date]() ||
		typ == reflect.TypeFor[Time]() || typ == reflect.TypeFor[Timestamp]() ||
		typ == reflect.TypeFor[BigDecimal]() || typ == reflect.TypeFor[YearMonthInterval]() ||
		typ == reflect.TypeFor[TimeInterval]() || typ == reflect.TypeFor[DayTimeInterval]() ||
		typ == reflect.TypeFor[SparseArray]() || typ == reflect.TypeFor[UniformMap]() ||
		typ == reflect.TypeFor[UniformArray]() || typ == reflect.TypeFor[UniformCollection]() ||
		typ == reflect.TypeFor[QueryRecord]()
	if registry == nil || typ.Kind() != reflect.Struct || builtin || id < 1000 || version < 0 || write == nil || read == nil {
		return fmt.Errorf("%w: invalid registration for %v (type %d, version %d)", errInvalid, typ, id, version)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	reg := registration{id: id, versionable: versionable, version: version, typ: typ, lastIndex: lastIndex,
		write: func(w *Writer, value any) { write(w, value.(T)) },
		read:  func(r *Reader) any { return read(r) },
	}
	return registry.add(reg)
}

// The caller holds the registry lock across validation and publication of both mappings.
func (registry *Registry) add(reg registration) error {
	id, typ := reg.id, reg.typ
	if registry.byID == nil {
		registry.byID = make(map[int32]registration)
		registry.byType = make(map[reflect.Type]registration)
	}
	if _, ok := registry.byID[id]; ok {
		return fmt.Errorf("POF type ID %d already registered", id)
	}
	if _, ok := registry.byType[typ]; ok {
		return fmt.Errorf("POF type %v already registered", typ)
	}
	registry.byID[id] = reg
	registry.byType[typ] = reg
	return nil
}

// Codec holds the immutable mappings for a single session.
type Codec struct {
	byID   map[int32]registration
	byType map[reflect.Type]registration
}

// NewCodec takes a snapshot. A nil registry selects built-in types only.
func NewCodec(registry *Registry) *Codec {
	if registry == nil {
		return &Codec{}
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return &Codec{byID: maps.Clone(registry.byID), byType: maps.Clone(registry.byType)}
}

// Writer builds a portable record. Errors are returned by Serialize.
type Writer struct {
	obj  object
	err  error
	next int64
}

// Write adds an indexed property. Indexes must be strictly increasing, even
// for omitted values. Pass *string for a nullable Java String. After the
// first property, primitive integer zero, false and nil strings are omitted.
// An untyped nil writes an explicit object null at every index.
func (w *Writer) Write(index int32, value any) {
	w.write(index, value, false)
}

// WriteObject adds an explicit property like Java PofWriter.writeObject.
// It preserves boxed integer widths, zero, false and null at any index.
// Use Write for a Java primitive property such as writeLong.
func (w *Writer) WriteObject(index int32, value any) {
	w.write(index, value, true)
}

func (w *Writer) write(index int32, value any, boxed bool) {
	if w.err != nil {
		return
	}
	if index == math.MaxInt32 || int64(index) < w.next {
		w.err = fmt.Errorf("%w: property index %d out of order", errInvalid, index)
		return
	}
	w.next = int64(index) + 1
	// Java writes the first property explicitly, even at a nonzero index.
	// Subsequent primitive properties are sparse. Root values stay boxed.
	value, keep := propertyValue(value, boxed || len(w.obj.fields) == 0)
	if !keep {
		return
	}
	if len(w.obj.fields) >= maxItems-1 {
		w.err = errLimit
		return
	}
	w.obj.fields = append(w.obj.fields, property{index, value})
}

func propertyValue(value any, explicit bool) (any, bool) {
	if s, ok := value.(*string); ok {
		if s == nil {
			return nil, explicit
		}
		return *s, true
	}
	if explicit {
		return value, true
	}
	switch v := value.(type) {
	case bool:
		return compactBool(v), v
	case int, int16, int32, int64:
		n := reflect.ValueOf(v).Int()
		if n >= -1 && n <= 22 {
			return compactInt(n), n != 0
		}
	}
	return value, true
}

// Reader reads indexed properties from one portable record.
type Reader struct {
	obj object
	err error
}

// Version returns the encoded data version.
func (r *Reader) Version() int32 { return r.obj.version }

// Read returns a property, using the Go zero value for a missing field.
// Type mismatches are returned by Deserialize.
func Read[T any](r *Reader, index int32) T {
	v, _ := ReadOptional[T](r, index)
	return v
}

// ReadOptional distinguishes a present value (including an empty string)
// from a missing or null property. Read errors propagate through Deserialize.
func ReadOptional[T any](r *Reader, index int32) (T, bool) {
	var zero T
	if r.err != nil {
		return zero, false
	}
	if index < 0 || index == math.MaxInt32 || (r.obj.evolution.typeID != 0 && index > r.obj.evolution.lastIndex) {
		r.err = fmt.Errorf("%w: property index %d outside schema", errInvalid, index)
		return zero, false
	}
	for _, field := range r.obj.fields {
		if field.index > index {
			break
		}
		if field.index == index && field.value != nil {
			v, err := as[T](field.value)
			if err != nil {
				r.err = fmt.Errorf("POF property %d: %w", index, err)
				return zero, false
			}
			return v, true
		}
	}
	return zero, false
}
