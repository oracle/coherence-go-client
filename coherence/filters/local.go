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
)

// LocalScalar lists the exact value types accepted by [CompileLocal].
type LocalScalar interface{ int32 | int64 | string }

// CompileLocal snapshots a scalar identity predicate for detached local rows.
// The returned function treats nil as a present null. It accepts constants,
// comparisons, In, Between, IsNil, IsNotNil and their logical combinations.
// Strings use Java UTF-16 ordering. Widths must match V. Compilation rejects
// more than 64 levels or 65,536 total filter occurrences and membership values.
func CompileLocal[V LocalScalar](predicate Filter) (func(*V) bool, error) {
	c := localCompiler[V]{remaining: 65536}
	test := c.compile(predicate, 0)
	if test == nil {
		return nil, errors.New("unsupported, malformed or excessive local scalar predicate")
	}
	return test, nil
}

type localCompiler[V LocalScalar] struct{ remaining int }

func (c *localCompiler[V]) compile(f Filter, depth int) func(*V) bool {
	if depth >= 64 || c.remaining <= 0 || controls.Missing(f) {
		return nil
	}
	c.remaining--
	switch p := f.(type) {
	case *alwaysFilter:
		return func(*V) bool { return true }
	case *neverFilter:
		return func(*V) bool { return false }
	case *notFilter:
		test := c.compile(p.Filter, depth+1)
		if test == nil {
			return nil
		}
		return func(v *V) bool { return !test(v) }
	case *allFilter, *betweenFilter[V], *anyFilter, *orFilter, *xorFilter:
		return c.group(f, depth)
	default:
		return c.leaf(f)
	}
}

func (c *localCompiler[V]) group(f Filter, depth int) func(*V) bool {
	parts := f.(interface{ predicates() []Filter }).predicates()
	if len(parts) == 0 || len(parts) > c.remaining {
		return nil
	}
	tests := make([]func(*V) bool, len(parts))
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
		return func(v *V) bool { return tests[0](v) != tests[1](v) }
	}
	all := false
	switch f.(type) {
	case *allFilter, *betweenFilter[V]:
		all = true
	}
	return func(v *V) bool {
		for _, test := range tests {
			if test(v) != all {
				return !all
			}
		}
		return all
	}
}

func (c *localCompiler[V]) leaf(f Filter) func(*V) bool {
	identity := func(x any) bool {
		return !controls.Missing(x) && reflect.TypeOf(x) == reflect.TypeOf(extractors.Identity[V]())
	}
	switch p := f.(type) {
	case *isNilFilter[V]:
		if identity(p.Extractor) {
			return func(v *V) bool { return v == nil }
		}
	case *isNotNilFilter[V]:
		if identity(p.Extractor) {
			return func(v *V) bool { return v != nil }
		}
	case *inFilter[V]:
		if !identity(p.Extractor) || len(p.Value) > c.remaining {
			return nil
		}
		c.remaining -= len(p.Value)
		allowed := make(map[V]bool, len(p.Value))
		for _, v := range p.Value {
			if !validProposal(v) {
				return nil
			}
			allowed[v] = true
		}
		return func(v *V) bool { return v != nil && allowed[*v] }
	default:
		operand, test := proposalOperand[V](f)
		if operand == nil || !identity(operand.Extractor) {
			return nil
		}
		_, unequal := f.(*notEqualsFilter[V])
		return func(v *V) bool {
			if v == nil {
				return unequal
			}
			return test(*v)
		}
	}
	return nil
}
