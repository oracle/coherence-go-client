/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// The input is a POF value with a wire width. Arithmetic returns a
// BigDecimal coefficient and scale, independent of that input width.
type decimalAggregator struct {
	*abstractAggregatorWithExtractor[pof.BigDecimal, pof.Decimal]
	id int32
}

func decimal(name string, id int32, e extractors.ValueExtractor[any, pof.BigDecimal]) Aggregator[pof.Decimal] {
	a := &decimalAggregator{id: id}
	a.abstractAggregatorWithExtractor = newAbstractAggregatorWithExtractor(name, e, a)
	return a
}

func (a *decimalAggregator) POFControl() ctl.Object {
	return ctl.New(a.id, false, ctl.Nested(*a.Extractor))
}

func (a *decimalAggregator) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: %s requires a POF session", pof.ErrUnsupported, a.Type)
}

// DecimalMin returns the smallest non-null Java BigDecimal, or nil for
// no values. Requires a POF session.
func DecimalMin(e extractors.ValueExtractor[any, pof.BigDecimal]) Aggregator[pof.Decimal] {
	return decimal("BigDecimalMin", 22, e)
}

// DecimalMax returns the largest non-null Java BigDecimal, or nil for
// no values. Requires a POF session.
func DecimalMax(e extractors.ValueExtractor[any, pof.BigDecimal]) Aggregator[pof.Decimal] {
	return decimal("BigDecimalMax", 21, e)
}

// DecimalSum adds non-null Java BigDecimals, preserving the returned
// coefficient and scale. No values yields nil. Requires a POF session.
func DecimalSum(e extractors.ValueExtractor[any, pof.BigDecimal]) Aggregator[pof.Decimal] {
	return decimal("BigDecimalSum", 23, e)
}

// DecimalAverage returns Java's rounded BigDecimal mean of non-null
// decimals, or nil for no values. Requires a POF session.
func DecimalAverage(e extractors.ValueExtractor[any, pof.BigDecimal]) Aggregator[pof.Decimal] {
	return decimal("BigDecimalAverage", 20, e)
}
