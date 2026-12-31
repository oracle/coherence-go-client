/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"errors"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/localscalar"
)

// LocalScalar lists the exact value types accepted by [CompileLocal].
type LocalScalar interface{ localscalar.Value }

// CompileLocal snapshots a scalar identity predicate for detached local rows.
// The returned function treats nil as a present null. It accepts constants,
// comparisons, In, Between, IsNil, IsNotNil and their logical combinations.
// Boolean false sorts before true; strings use Java UTF-16 ordering.
// Numeric widths must match V. Compilation rejects
// more than 64 levels or 65,536 total filter occurrences and membership values.
func CompileLocal[V LocalScalar](predicate Filter) (func(*V) bool, error) {
	c := localCompiler[*V]{remaining: localLimit, leaf: func(f Filter, remaining *int) func(*V) bool {
		x, test := scalarLeaf[V](f, remaining)
		if controls.Missing(x) || reflect.TypeOf(x) != reflect.TypeOf(extractors.Identity[V]()) {
			return nil
		}
		return test
	}}
	test := c.compile(predicate, 0)
	if test == nil {
		return nil, errors.New("unsupported, malformed or excessive local scalar predicate")
	}
	return test, nil
}

const localLimit = 65536

type localCompiler[T any] struct {
	remaining int
	leaf      func(Filter, *int) func(T) bool
}

func (c *localCompiler[T]) compile(f Filter, depth int) func(T) bool {
	if depth >= 64 || c.remaining <= 0 || controls.Missing(f) {
		return nil
	}
	c.remaining--
	switch p := f.(type) {
	case *alwaysFilter:
		return func(T) bool { return true }
	case *neverFilter:
		return func(T) bool { return false }
	case *notFilter:
		test := c.compile(p.Filter, depth+1)
		if test == nil {
			return nil
		}
		return func(v T) bool { return !test(v) }
	case *allFilter, *betweenFilter[bool], *betweenFilter[int8], *betweenFilter[int16], *betweenFilter[int32], *betweenFilter[int64], *betweenFilter[string], *anyFilter, *orFilter, *xorFilter:
		return c.group(f, depth)
	default:
		return c.leaf(f, &c.remaining)
	}
}

func (c *localCompiler[T]) group(f Filter, depth int) func(T) bool {
	parts := f.(interface{ predicates() []Filter }).predicates()
	if len(parts) == 0 || len(parts) > c.remaining {
		return nil
	}
	tests := make([]func(T) bool, len(parts))
	for i, child := range parts {
		tests[i] = c.compile(child, depth+1)
		if tests[i] == nil {
			return nil
		}
	}
	if _, ok := f.(*xorFilter); ok {
		if len(tests) != 2 {
			return nil
		}
		return func(v T) bool { return tests[0](v) != tests[1](v) }
	}
	all := false
	switch f.(type) {
	case *allFilter, *betweenFilter[bool], *betweenFilter[int8], *betweenFilter[int16], *betweenFilter[int32], *betweenFilter[int64], *betweenFilter[string]:
		all = true
	}
	return func(v T) bool {
		for _, test := range tests {
			if test(v) != all {
				return !all
			}
		}
		return all
	}
}

func scalarLeaf[V LocalScalar](f Filter, remaining *int) (extractors.ValueExtractor[any, V], func(*V) bool) {
	switch p := f.(type) {
	case *isNilFilter[V]:
		return p.Extractor, func(v *V) bool { return v == nil }
	case *isNotNilFilter[V]:
		return p.Extractor, func(v *V) bool { return v != nil }
	case *inFilter[V]:
		if len(p.Value) > *remaining {
			return nil, nil
		}
		*remaining -= len(p.Value)
		allowed := make(map[V]bool, len(p.Value))
		for _, v := range p.Value {
			if !localscalar.Valid(v) {
				return nil, nil
			}
			allowed[v] = true
		}
		return p.Extractor, func(v *V) bool { return v != nil && allowed[*v] }
	default:
		operand, test := proposalOperand[V](f)
		if operand == nil {
			return nil, nil
		}
		_, unequal := f.(*notEqualsFilter[V])
		return operand.Extractor, func(v *V) bool {
			if v == nil {
				return unequal
			}
			return test(*v)
		}
	}
}

type localRow[K comparable, V any] struct {
	key   K
	value *V
}

// CompileLocalEntry snapshots a predicate for detached entries, including
// mixed key, scalar value and bounded struct field paths. See [CompileLocal]
// for the operation and size limits and [extractors.LocalAccessor] for the
// selector rules. Even unreachable branches must be supported.
func CompileLocalEntry[K comparable, V any](predicate Filter) (func(K, *V) bool, error) {
	c := localCompiler[localRow[K, V]]{remaining: localLimit, leaf: entryLeaf[K, V]}
	test := c.compile(predicate, 0)
	if test == nil {
		return nil, errors.New("unsupported, malformed or excessive local entry predicate")
	}
	return func(k K, v *V) bool { return test(localRow[K, V]{k, v}) }, nil
}

func entryLeaf[K comparable, V any](f Filter, remaining *int) func(localRow[K, V]) bool {
	if t := entryComparison[K, V, bool](f, remaining); t != nil {
		return t
	}
	if t := entryComparison[K, V, int8](f, remaining); t != nil {
		return t
	}
	if t := entryComparison[K, V, int16](f, remaining); t != nil {
		return t
	}
	if t := entryComparison[K, V, int32](f, remaining); t != nil {
		return t
	}
	if t := entryComparison[K, V, int64](f, remaining); t != nil {
		return t
	}
	return entryComparison[K, V, string](f, remaining)
}

func entryComparison[K comparable, V any, E LocalScalar](f Filter, remaining *int) func(localRow[K, V]) bool {
	x, match := scalarLeaf[E](f, remaining)
	if match == nil {
		return nil
	}
	read, err := extractors.LocalAccessor[K, V](x)
	if err != nil {
		return nil
	}
	return func(r localRow[K, V]) bool { return match(read(r.key, r.value)) }
}
