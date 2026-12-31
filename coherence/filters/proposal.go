/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"cmp"
	"errors"
	"reflect"
	"slices"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

// SplitProposal separates a conjunction of key predicates and scalar
// identity comparisons into a server key guard and a proposed-value test.
// The returned test accepts immutable int32 or valid UTF-8 string operands.
// Arbitrary property extraction and mixed key/value disjunctions are unsafe
// to evaluate in the client and are rejected.
func SplitProposal[V int32 | string](predicate Filter) (Filter, func(V) bool, error) {
	var guards []Filter
	var tests []func(V) bool
	var visit func(Filter) bool
	visit = func(f Filter) bool {
		if IsKeyPredicate(f) {
			guards = append(guards, f)
			return true
		}
		var children []Filter
		switch p := f.(type) {
		case *allFilter:
			children = p.Filters
		case *betweenFilter[V]:
			children = p.Filters
		default:
			test := proposalCondition[V](f)
			if test == nil {
				return false
			}
			tests = append(tests, test)
			return true
		}
		for _, child := range children {
			if !visit(child) {
				return false
			}
		}
		return true
	}
	if !IsViewPredicate(predicate) || !visit(predicate) || len(tests) == 0 {
		return nil, nil, errors.New("expected a conjunction of key guards and proposed int32 or string identity comparisons")
	}
	guard := Always()
	if len(guards) == 1 {
		guard = guards[0]
	} else if len(guards) > 1 {
		guard = All(guards...)
	}
	return guard, func(value V) bool {
		if !validProposal(value) {
			return false
		}
		for _, test := range tests {
			if !test(value) {
				return false
			}
		}
		return true
	}, nil
}

func validProposal[V int32 | int64 | string](v V) bool {
	s, ok := any(v).(string)
	return !ok || utf8.ValidString(s)
}

// Disjunction is safe only inside the proposed-value test. Moving any
// branch to the independent server key guard would change membership.
func proposalCondition[V int32 | string](f Filter) func(V) bool {
	var children []Filter
	switch p := f.(type) {
	case *anyFilter:
		children = p.Filters
	case *orFilter:
		children = p.Filters
	default:
		return proposalComparison[V](f)
	}
	if len(children) == 0 {
		return nil
	}
	tests := make([]func(V) bool, 0, len(children))
	for _, child := range children {
		test := proposalComparison[V](child)
		if test == nil {
			return nil
		}
		tests = append(tests, test)
	}
	return func(v V) bool {
		for _, test := range tests {
			if test(v) {
				return true
			}
		}
		return false
	}
}

func proposalComparison[V int32 | string](f Filter) func(V) bool {
	if in, ok := f.(*inFilter[V]); ok {
		if len(in.Value) == 0 || reflect.TypeOf(in.Extractor) != reflect.TypeOf(extractors.Identity[V]()) {
			return nil
		}
		allowed := make(map[V]bool, len(in.Value))
		for _, v := range in.Value {
			if !validProposal(v) {
				return nil
			}
			allowed[v] = true
		}
		return func(v V) bool { return allowed[v] }
	}
	p, test := proposalOperand[V](f)
	if p == nil || reflect.TypeOf(p.Extractor) != reflect.TypeOf(extractors.Identity[V]()) {
		return nil
	}
	return test
}

func proposalOperand[V int32 | int64 | string](f Filter) (*comparisonFilter[V], func(V) bool) {
	var p *comparisonFilter[V]
	var accept func(int) bool
	switch leaf := f.(type) {
	case *equalsFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n == 0 }
	case *notEqualsFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n != 0 }
	case *lessFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n < 0 }
	case *lessEqualsFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n <= 0 }
	case *greaterFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n > 0 }
	case *greaterEqualsFilter[V]:
		p, accept = leaf.comparisonFilter, func(n int) bool { return n >= 0 }
	default:
		return nil, nil
	}
	if p == nil || !validProposal(p.Value) {
		return nil, nil
	}
	bound := p.Value
	if s, ok := any(bound).(string); ok {
		// Java String.compareTo orders UTF-16 code units, including surrogate pairs.
		units := utf16.Encode([]rune(s))
		return p, func(v V) bool { return accept(slices.Compare(utf16.Encode([]rune(any(v).(string))), units)) }
	}
	return p, func(v V) bool { return accept(cmp.Compare(v, bound)) }
}
