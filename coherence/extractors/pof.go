/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"

func (*identityExtractor[T, E]) POFControl() ctl.Object { return ctl.New(52) }
func (e *universalExtractor[T, E]) POFControl() ctl.Object {
	if e.Name == "" {
		return ctl.Object{}
	}
	return ctl.New(192, e.Name)
}
func (e *chainedExtractor[T, E]) POFControl() ctl.Object {
	return ctl.New(50, ctl.Children(e.Extractors))
}
func (e *compositeExtractor[T, E]) POFControl() ctl.Object {
	if len(e.Extractors) == 0 {
		return ctl.Object{}
	}
	return ctl.New(54, ctl.Children(e.Extractors))
}
func (e *extractorComparator[E]) POFControl() ctl.Object {
	if e.Extractor == nil {
		return ctl.Object{}
	}
	return ctl.New(44, ctl.Nested(*e.Extractor))
}

// POFControl maps the two supported sort directions. The comparator occupies
// property 0 and the primitive null-first flag occupies property 1.
func (c *SafeComparator[E]) POFControl() ctl.Object {
	switch c.Type {
	case safeComparatorType:
		return ctl.New(43, ctl.Nested(c.Comparator), ctl.PrimitiveBool(true))
	case inverseComparatorType:
		return ctl.New(42, ctl.Nested(c.Comparator), ctl.PrimitiveBool(true))
	default:
		return ctl.Object{}
	}
}

type naturalComparator[E any] struct {
	Type      string `json:"@class"`
	NullFirst bool   `json:"nullFirst"`
}

func (*naturalComparator[E]) Compare(E, E) (int, error) { return 0, nil }
func (c *naturalComparator[E]) POFControl() ctl.Object {
	return ctl.New(43, nil, ctl.PrimitiveBool(c.NullFirst))
}

// Safe compares values in their natural order on the server and controls
// whether a null sorts before or after a non-null value.
func Safe[E any](nullFirst bool) Comparator[E] {
	return &naturalComparator[E]{Type: safeComparatorType, NullFirst: nullFirst}
}
