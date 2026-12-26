/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"maps"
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
	id, version int32
	typ         reflect.Type
	write       func(*Writer, any)
	read        func(*Reader) any
}

// Register maps a Go struct to a portable type. The application owns the type
// ID, version and property indexes. Use int32 for Integer and int64 for Long.
func Register[T any](registry *Registry, id, version int32, write func(*Writer, T), read func(*Reader) T) error {
	typ := reflect.TypeFor[T]()
	if registry == nil || typ.Kind() != reflect.Struct || id < 1000 || version < 0 || write == nil || read == nil {
		return fmt.Errorf("%w: invalid registration for %v (type %d, version %d)", errInvalid, typ, id, version)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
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
	reg := registration{id: id, version: version, typ: typ,
		write: func(w *Writer, value any) { write(w, value.(T)) },
		read:  func(r *Reader) any { return read(r) },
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

// Write adds an indexed property. Indexes must be strictly increasing.
func (w *Writer) Write(index int32, value any) {
	if w.err != nil {
		return
	}
	if int64(index) < w.next {
		w.err = fmt.Errorf("%w: property index %d out of order", errInvalid, index)
		return
	}
	w.next = int64(index) + 1
	if len(w.obj.fields) >= maxItems-1 {
		w.err = errLimit
		return
	}
	// Match PofWriter.writeLong for primitive long properties, including
	// omission of the default value in a sparse portable record. Boxed
	// Long roots always retain the explicit type tag.
	if n, ok := value.(int64); ok {
		if n == 0 {
			return
		}
		if n >= -1 && n <= 22 {
			value = compactInt(n)
		}
	}
	w.obj.fields = append(w.obj.fields, property{index, value})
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
	var zero T
	if r.err != nil {
		return zero
	}
	if index < 0 {
		r.err = fmt.Errorf("%w: negative property index", errInvalid)
		return zero
	}
	for _, field := range r.obj.fields {
		if field.index > index {
			break
		}
		if field.index == index {
			v, err := as[T](field.value)
			if err != nil {
				r.err = fmt.Errorf("POF property %d: %w", index, err)
			}
			return v
		}
	}
	return zero
}
