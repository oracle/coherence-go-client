/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
	"strings"
)

func (*identityExtractor[T, E]) POFControl() ctl.Object { return ctl.New(52) }
func (e *universalExtractor[T, E]) POFControl() ctl.Object {
	if strings.TrimSpace(e.Name) == "" {
		return ctl.Object{}
	}
	return ctl.New(192, e.Name)
}
func (e *compositeExtractor[T, E]) POFControl() ctl.Object {
	if len(e.Extractors) == 0 {
		return ctl.Object{}
	}
	if e.Type == chainedExtractorType {
		return ctl.New(50, ctl.Children(e.Extractors))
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
