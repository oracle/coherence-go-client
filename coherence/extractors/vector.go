/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	"fmt"
	"math"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

type binaryQuantIndex[E any] struct {
	ValueExtractor[any, E]
	factor int
}

// BinaryQuantIndex builds a POF binary quantization index for AddIndex and
// RemoveIndex. Pass false for sorted. The default oversampling factor is 3.
func BinaryQuantIndex[E any](extractor ValueExtractor[any, E], oversampling ...int) ValueExtractor[any, E] {
	factor := 3
	switch len(oversampling) {
	case 0:
	case 1:
		factor = oversampling[0]
	default:
		factor = 0
	}
	return &binaryQuantIndex[E]{extractor, factor}
}

func (*binaryQuantIndex[E]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: BinaryQuantIndex requires POF", pof.ErrUnsupported)
}

func (idx *binaryQuantIndex[E]) POFControl() ctl.Object {
	id, ok := pofcontrol.VectorExtractor(idx.ValueExtractor)
	if !ok || idx.factor <= 0 || idx.factor > math.MaxInt32 {
		return ctl.Object{}
	}
	// After a fieldless IdentityExtractor Java writes the next int explicitly.
	var factor any = ctl.PrimitiveInt(idx.factor)
	if id == 52 {
		factor = int32(idx.factor)
	}
	return ctl.New(937, ctl.Nested(idx.ValueExtractor), factor)
}
