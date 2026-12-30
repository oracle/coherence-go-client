/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// By compares objects by a property of the materialized value. The result
// compares whole objects, so properties of different types can be combined
// in one ChainedComparator. Key and binary paths require an original entry
// and cannot operate on a materialized value.
func By[E any](property ValueExtractor[any, E]) Comparator[any] {
	if !materialized(property) {
		return invalidOrder[any]{"By requires a materialized property"}
	}
	return &propertyOrder[E]{extractorComparator[E]{Type: extractorComparatorType, Extractor: &property}}
}

// Preserve the typed child extractor while comparing the enclosing values.
type propertyOrder[E any] struct{ extractorComparator[E] }

func (*propertyOrder[E]) Compare(any, any) (int, error) { return 0, nil }

// IsValueExtractor reports whether the extractor can run on a materialized
// value, without the entry or its binary form.
func IsValueExtractor[E any](e ValueExtractor[any, E]) bool {
	return materialized(e)
}

// Only identity, named properties and chains of those extractors can
// compare materialized values. An entry-based projection is not a property.
func materialized(part any) bool {
	needs, valid := entryRequirement(part)
	property, ok := part.(interface{ scalarProperty() bool })
	return valid && !needs && ok && property.scalarProperty()
}

func (e *abstractExtractor) scalarProperty() bool {
	return e.Type == identityExtractorType || e.Type == universalExtractorType
}

func (e *compositeExtractor[T, E]) scalarProperty() bool {
	return e.Type == chainedExtractorType && len(e.Extractors) != 0 && !slices.ContainsFunc(e.Extractors, func(child any) bool { return !materialized(child) })
}

type delegatedOrder[E any] struct {
	Type       string        `json:"@class"`
	Comparator Comparator[E] `json:"comparator,omitempty"`
	NullFirst  bool          `json:"nullFirst"`
}

func (*delegatedOrder[E]) Compare(E, E) (int, error) { return 0, nil }
func (c *delegatedOrder[E]) POFControl() ctl.Object {
	var delegate any
	if c.Comparator != nil {
		delegate = ctl.Nested(c.Comparator)
	}
	if c.Type == inverseComparatorType {
		return ctl.New(42, delegate, ctl.PrimitiveBool(true))
	}
	return ctl.New(43, delegate, ctl.PrimitiveBool(c.NullFirst))
}

// Safe compares values in their natural order on the server and controls
// whether a null sorts before or after a non-null value.
func Safe[E any](nullFirst bool) Comparator[E] {
	return &delegatedOrder[E]{Type: safeComparatorType, NullFirst: nullFirst}
}

// SafeWith orders null values explicitly and delegates other comparisons.
func SafeWith[E any](delegate Comparator[E], nullFirst bool) Comparator[E] {
	if !IsValueComparator(delegate) {
		return invalidOrder[E]{"missing or unsupported SafeWith comparator"}
	}
	return &delegatedOrder[E]{Type: safeComparatorType, Comparator: delegate, NullFirst: nullFirst}
}

// Inverse reverses the supplied comparator, or natural order if omitted.
func Inverse[E any](delegate ...Comparator[E]) Comparator[E] {
	order := &delegatedOrder[E]{Type: inverseComparatorType, NullFirst: true}
	if len(delegate) == 0 {
		return order
	}
	if len(delegate) != 1 || !IsValueComparator(delegate[0]) {
		return invalidOrder[E]{"Inverse expects at most one supported comparator"}
	}
	order.Comparator = delegate[0]
	return order
}

type chainedOrder[E any] struct {
	Type        string          `json:"@class"`
	Comparators []Comparator[E] `json:"comparators"`
}

func (*chainedOrder[E]) Compare(E, E) (int, error) { return 0, nil }
func (c *chainedOrder[E]) POFControl() ctl.Object  { return ctl.New(40, ctl.Children(c.Comparators)) }

// ChainedComparator compares values in order, using each subsequent
// comparator to break ties. Supply at least one built-in comparator.
func ChainedComparator[E any](orders ...Comparator[E]) Comparator[E] {
	if len(orders) == 0 {
		return invalidOrder[E]{"empty comparator chain"}
	}
	for _, order := range orders {
		if !IsValueComparator(order) {
			return invalidOrder[E]{"missing or unsupported comparator in chain"}
		}
	}
	return &chainedOrder[E]{comparatorsBasePackage + "ChainedComparator", slices.Clone(orders)}
}

// IsValueComparator reports whether order is a built-in comparator for
// materialized values. Entry-dependent extractors cannot compare projections.
func IsValueComparator[E any](order Comparator[E]) bool {
	switch o := order.(type) {
	case *SafeComparator[E]:
		return o != nil && o.Comparator != nil && o.Comparator.Extractor != nil && materialized(*o.Comparator.Extractor)
	case *delegatedOrder[E], *chainedOrder[E], interface{ byProperty() }:
		return !reflect.ValueOf(o).IsNil()
	}
	return false
}

func (*propertyOrder[E]) byProperty() {}

type invalidOrder[E any] struct{ reason string }

func (o invalidOrder[E]) Compare(E, E) (int, error) {
	return 0, fmt.Errorf("%w: %s", pof.ErrUnsupported, o.reason)
}
func (o invalidOrder[E]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: %s", pof.ErrUnsupported, o.reason)
}
