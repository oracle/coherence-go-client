/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	"fmt"
	"reflect"
	"strings"
)

// LocalAccessor compiles a selector on a detached view row. Key and Identity
// require an exact scalar type. Extract resolves one direct exported field
// by JSON name (or Go name if untagged), on the decoded struct. A nil
// record or nil field yields nil. The function can return a pointer into
// the supplied row and does not perform any serialization or remote access.
func LocalAccessor[K comparable, V any, E int32 | int64 | string](selector ValueExtractor[any, E]) (func(K, *V) *E, error) {
	switch x := selector.(type) {
	case *identityExtractor[any, E]:
		if x != nil && reflect.TypeFor[V]() == reflect.TypeFor[E]() {
			return func(_ K, value *V) *E { return any(value).(*E) }, nil
		}
	case *keyExtractor[E]:
		if x != nil && reflect.TypeFor[K]() == reflect.TypeFor[E]() {
			if id, ok := x.Extractor.(*identityExtractor[any, E]); ok && id != nil {
				return func(key K, _ *V) *E { return any(&key).(*E) }, nil
			}
		}
	case *universalExtractor[any, E]:
		if name, _, ok := ProposalProperty(selector, "json"); ok {
			return localField[K, V, E](name)
		}
	}
	return nil, fmt.Errorf("unsupported local extractor %T for key %v and value %v", selector, reflect.TypeFor[K](), reflect.TypeFor[V]())
}

func localField[K comparable, V, E any](name string) (func(K, *V) *E, error) {
	t := reflect.TypeFor[V]()
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("field %q requires a struct, got %v", name, t)
	}
	index := -1
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		label, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if label == "-" || !field.IsExported() || field.Anonymous {
			continue
		}
		if label == "" {
			label = field.Name
		}
		if label == name {
			if index >= 0 {
				return nil, fmt.Errorf("ambiguous field %q in %v", name, t)
			}
			index = i
		}
	}
	if index < 0 {
		return nil, fmt.Errorf("unknown local field %q in %v", name, t)
	}
	ft := t.Field(index).Type
	pointer := ft == reflect.TypeFor[*E]()
	if !pointer && ft != reflect.TypeFor[E]() {
		return nil, fmt.Errorf("local field %q has type %v, expected %v or pointer", name, ft, reflect.TypeFor[E]())
	}
	return func(_ K, v *V) *E {
		if v == nil {
			return nil
		}
		field := reflect.ValueOf(v).Elem().Field(index)
		if !pointer {
			field = field.Addr()
		}
		return field.Interface().(*E)
	}, nil
}
