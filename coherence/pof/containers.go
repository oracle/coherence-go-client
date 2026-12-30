/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import "fmt"

func writeSequence[T any](w *writer, tag int32, typ UniformType, values []T, depth int) error {
	if len(values) > w.remaining {
		return errLimit
	}
	w.packed(int64(tag))
	if tag == tUniformArray || tag == tUniformCollection {
		if err := w.declaration(typ); err != nil {
			return err
		}
	}
	w.packed(int64(len(values)))
	for _, value := range values {
		if err := w.element(value, depth+1, typ); err != nil {
			return err
		}
	}
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (w *writer) sparse(x SparseArray, depth int) error {
	if x.Length < 0 || len(x.Entries) > int(x.Length) {
		return errInvalid
	}
	// Each present field consumes one item in element. Charge holes here.
	if err := w.consume(int(x.Length) - len(x.Entries)); err != nil {
		return err
	}
	if x.ElementType == 0 {
		w.packed(tSparseArray)
	} else {
		w.packed(tUniformSparseArray)
		if err := w.declaration(x.ElementType); err != nil {
			return err
		}
	}
	w.packed(int64(x.Length))
	prev := int32(-1)
	for _, field := range x.Entries {
		if field.Index <= prev || field.Index >= x.Length {
			return errInvalid
		}
		w.packed(int64(field.Index))
		if err := w.element(field.Value, depth+1, x.ElementType); err != nil {
			return err
		}
		prev = field.Index
	}
	w.packed(-1)
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (w *writer) mapping(keyType, valueType UniformType, entries Map, depth int) error {
	if len(entries) > w.remaining/2 {
		return errLimit
	}
	switch {
	case keyType == 0:
		w.packed(tMap)
	case valueType == 0:
		w.packed(tUniformKeysMap)
	default:
		w.packed(tUniformMap)
	}
	if keyType != 0 {
		if err := w.declaration(keyType); err != nil {
			return err
		}
	}
	if valueType != 0 {
		if err := w.declaration(valueType); err != nil {
			return err
		}
	}
	w.packed(int64(len(entries)))
	seen := make(mapKeys, len(entries))
	for _, pair := range entries {
		start := len(w.data)
		if err := w.element(pair.Key, depth+1, keyType); err != nil {
			return err
		}
		if err := seen.addDeclared(keyType, pair.Key, w.data[start:]); err != nil {
			return err
		}
		if err := w.element(pair.Value, depth+1, valueType); err != nil {
			return err
		}
	}
	if len(w.data) > maxBytes {
		return errLimit
	}
	return nil
}

func (r *reader) sequence(tag int32, typ UniformType, depth int) (any, error) {
	n, err := r.count(1)
	if err != nil {
		return nil, err
	}
	var values []any
	if !r.validateOnly {
		values = make([]any, n)
	}
	for i := range n {
		v, err := r.element(depth+1, typ)
		if err != nil {
			return nil, err
		}
		if !r.validateOnly {
			values[i] = v
		}
	}
	if r.validateOnly {
		return nil, nil
	}
	switch tag {
	case tArray:
		return ObjectArray(values), nil
	case tUniformCollection:
		return UniformCollection{typ, values}, nil
	case tUniformArray:
		return UniformArray{typ, values}, nil
	default:
		return values, nil
	}
}

func (r *reader) sparse(tag int32, depth int) (any, error) {
	var x SparseArray
	var err error
	if tag == tUniformSparseArray {
		x.ElementType, err = r.declaration()
		if err != nil {
			return nil, err
		}
	}
	x.Length, err = r.int32()
	if err != nil {
		return nil, err
	}
	// Reserve the logical size once. Allocate only for present entries.
	if err = r.consume(int(x.Length)); err != nil {
		return nil, err
	}
	prev := int32(-1)
	for {
		index, err := r.int32()
		if err != nil {
			return nil, err
		}
		if index == -1 {
			return x, nil
		}
		if index <= prev || index >= x.Length {
			return nil, errInvalid
		}
		value, err := r.element(depth+1, x.ElementType)
		if err != nil {
			return nil, err
		}
		if !r.validateOnly {
			x.Entries = append(x.Entries, Field{index, value})
		}
		prev = index
	}
}

func (r *reader) mapping(tag int32, depth int) (any, error) {
	keyType, valueType, n, err := r.mapHeader(tag)
	if err != nil {
		return nil, err
	}
	var entries Map
	if !r.validateOnly {
		entries = make(Map, n)
	}
	var seen mapKeys
	// Compare the encoded payload of uniform keys even when validation
	// skips binding an application type. No application equality is inferred.
	if tag != tMap || (!r.validateOnly && !r.operationResult) {
		seen = make(mapKeys, n)
	}
	for i := range n {
		start := r.data
		key, err := r.element(depth+1, keyType)
		if err != nil {
			return nil, err
		}
		if seen != nil {
			if err = seen.addDeclared(keyType, key, start[:len(start)-len(r.data)]); err != nil {
				return nil, err
			}
		}
		value, err := r.element(depth+1, valueType)
		if err != nil {
			return nil, err
		}
		if !r.validateOnly {
			entries[i] = MapEntry{key, value}
		}
	}
	if r.validateOnly {
		return nil, nil
	}
	if tag == tMap {
		return entries, nil
	}
	return UniformMap{keyType, valueType, entries}, nil
}

// Declared slots already enforce their exact type. Identify duplicate keys
// by encoded payload, including for records with non-comparable Go fields.
func (seen mapKeys) addDeclared(typ UniformType, key any, frame []byte) error {
	if typ >= 1000 || typ.decimal() {
		return seen.addFrame(frame)
	}
	return seen.add(key, frame)
}

func (r *reader) mapHeader(tag int32) (keyType, valueType UniformType, n int, err error) {
	switch tag {
	case tMap:
	case tUniformKeysMap, tUniformMap:
		if keyType, err = r.declaration(); err != nil {
			return
		}
		if tag == tUniformMap {
			if valueType, err = r.declaration(); err != nil {
				return
			}
		}
	default:
		err = fmt.Errorf("%w: expected a POF map", ErrUnsupported)
		return
	}
	n, err = r.count(2)
	return
}
