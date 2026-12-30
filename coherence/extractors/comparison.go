/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	"fmt"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Compare compares two properties of the same value on the server.
// Without a comparator Java subtracts numeric operands (choose the promoted
// result type for R). For other operands or an explicit comparator, use
// int32 for R and test the sign. Neither child can require an original entry.
func Compare[R, E any](left, right ValueExtractor[any, E], order ...Comparator[E]) ValueExtractor[any, R] {
	if !materialized(left) || !materialized(right) || len(order) > 1 || len(order) == 1 && !IsValueComparator(order[0]) {
		return invalidExtractor[R]{"Compare requires two value properties and at most one value comparator"}
	}
	c := &comparison[R, E]{abstractExtractor: abstractExtractor{Type: "util.extractor.ComparisonValueExtractor"}, Extractors: []any{left, right}}
	if len(order) == 1 {
		c.Comparator = order[0]
	}
	return c
}

type comparison[R, E any] struct {
	abstractExtractor
	Extractors []any         `json:"extractors"`
	Comparator Comparator[E] `json:"comparator,omitempty"`
}

func (*comparison[R, E]) Extract(any) (R, error) {
	var zero R
	return zero, fmt.Errorf("Compare requires server extraction")
}
func (c *comparison[R, E]) POFControl() ctl.Object {
	var order any
	if c.Comparator != nil {
		order = ctl.Nested(c.Comparator)
	}
	return ctl.New(57, ctl.Children(c.Extractors), order)
}
