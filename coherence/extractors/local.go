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

	"github.com/oracle/coherence-go-client/v2/internal/localscalar"
)

// LocalAccessor compiles a selector on a detached view row. Key and Identity
// require an exact scalar type. Extract and Chained resolve up to 64 direct
// exported struct fields by JSON name (or Go name if untagged). Universal
// treats its name literally, including dots. Nil records, parent pointers
// and fields yield nil. Methods, maps, slices and embedded fields are not
// supported. The function can return a pointer into the supplied row and
// does not perform any serialization or remote access.
func LocalAccessor[K comparable, V any, E localscalar.Value](selector ValueExtractor[any, E]) (func(K, *V) *E, error) {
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
	}
	var names []string
	if path, ok := selector.(localPath); ok && path.localFields(&names, 0) {
		return localFields[K, V, E](names)
	}
	return nil, fmt.Errorf("unsupported local extractor %T for key %v and value %v", selector, reflect.TypeFor[K](), reflect.TypeFor[V]())
}

// Only built-in property and chained extractors implement this private
// interface. Copy names now; later mutation of an extractor cannot retarget
// an already compiled selection. Both nesting and total steps are bounded.
type localPath interface {
	localFields(*[]string, int) bool
}

func (e *universalExtractor[T, E]) localFields(names *[]string, depth int) bool {
	if depth > 64 || len(*names) >= 64 || e == nil || e.Type != universalExtractorType || !e.viewStep() {
		return false
	}
	*names = append(*names, e.Name)
	return true
}

func (e *compositeExtractor[T, E]) localFields(names *[]string, depth int) bool {
	if depth >= 64 || e == nil || e.Type != chainedExtractorType || len(e.Extractors) == 0 || len(e.Extractors) > 64-len(*names) {
		return false
	}
	for _, part := range e.Extractors {
		path, ok := part.(localPath)
		if !ok || !path.localFields(names, depth+1) {
			return false
		}
	}
	return true
}

func localFieldIndex(t reflect.Type, name string) (int, error) {
	if t.Kind() != reflect.Struct {
		return 0, fmt.Errorf("field %q requires a struct, got %v", name, t)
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
				return 0, fmt.Errorf("ambiguous field %q in %v", name, t)
			}
			index = i
		}
	}
	if index < 0 {
		return 0, fmt.Errorf("unknown local field %q in %v", name, t)
	}
	return index, nil
}

func localFields[K comparable, V, E any](names []string) (func(K, *V) *E, error) {
	t := reflect.TypeFor[V]()
	indexes := make([]int, len(names))
	for i, name := range names {
		index, err := localFieldIndex(t, name)
		if err != nil {
			return nil, err
		}
		indexes[i] = index
		t = t.Field(index).Type
		if i < len(names)-1 && t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
	}
	pointer := t == reflect.TypeFor[*E]()
	if !pointer && t != reflect.TypeFor[E]() {
		return nil, fmt.Errorf("local path %v has type %v, expected %v or pointer", names, t, reflect.TypeFor[E]())
	}
	return func(_ K, v *V) *E {
		if v == nil {
			return nil
		}
		field := reflect.ValueOf(v).Elem()
		for _, index := range indexes {
			if field.Kind() == reflect.Pointer {
				if field.IsNil() {
					return nil
				}
				field = field.Elem()
			}
			field = field.Field(index)
		}
		if !pointer {
			field = field.Addr()
		}
		return field.Interface().(*E)
	}, nil
}
