/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonresult

import (
	"encoding"
	"encoding/json"
	"reflect"
)

// Keep the original tokens until we know which destinations were dynamic.
// Concrete fields have already been decoded by encoding/json. A custom
// decoder owns its whole result, including any interfaces it populated.
func structured(data []byte, out any) error {
	if err := DecodeNumbers(data, out); err != nil {
		return err
	}
	return normalize(reflect.ValueOf(out).Elem())
}

func customDecoder(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[json.Unmarshaler]()) || t.Implements(reflect.TypeFor[encoding.TextUnmarshaler]())
}

func normalize(v reflect.Value) error {
	if !v.CanSet() || customDecoder(v.Addr().Type()) {
		return nil
	}
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			return normalize(v.Elem())
		}
	case reflect.Interface:
		if !v.IsNil() && v.Type().NumMethod() == 0 {
			value, err := dynamic(v.Interface())
			if err != nil {
				return err
			}
			v.Set(reflect.ValueOf(value))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).Tag.Get("json") == "-" {
				continue
			}
			if err := normalize(v.Field(i)); err != nil {
				return err
			}
		}
	case reflect.Array, reflect.Slice:
		for i := range v.Len() {
			if err := normalize(v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		// Map elements are not addressable. Normalize a settable copy.
		item := reflect.New(v.Type().Elem()).Elem()
		for it := v.MapRange(); it.Next(); {
			item.SetIterValue(it)
			if err := normalize(item); err != nil {
				return err
			}
			v.SetMapIndex(it.Key(), item)
		}
	}
	return nil
}
