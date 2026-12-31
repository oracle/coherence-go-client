/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"

	"github.com/oracle/coherence-go-client/v2/internal/controls"
)

// ValidateCompositeResult checks Object[] boundaries before a typed or raw
// decode. Walk unbound children with the normal wire limits and no callbacks.
func ValidateCompositeResult(data []byte, shape *controls.Composite) error {
	if len(data) == 0 || data[0] != fmtExt {
		return errFraming
	}
	if len(data)-1 > maxBytes {
		return errLimit
	}
	r := reader{data: data[1:], validateOnly: true}
	r.remaining = maxItems - 1
	if err := r.composite(shape, 0); err != nil {
		return err
	}
	if len(r.data) != 0 {
		return fmt.Errorf("%w: trailing bytes", errInvalid)
	}
	return nil
}

func (r *reader) composite(shape *controls.Composite, depth int) error {
	if shape == nil {
		_, err := r.value(depth)
		return err
	}
	if depth >= maxDepth {
		return errLimit
	}
	id, err := r.int32()
	if err != nil {
		return err
	}
	if id == vNull && shape.Optional {
		return nil
	}
	if id != tArray {
		return fmt.Errorf("%w: expected composite Object[]", errInvalid)
	}
	count, err := r.count(1)
	if err != nil {
		return err
	}
	if count != len(shape.Steps) {
		return fmt.Errorf("%w: expected %d processor results, got %d", errInvalid, len(shape.Steps), count)
	}
	for i, step := range shape.Steps {
		if err := r.composite(step, depth+1); err != nil {
			return fmt.Errorf("processor result %d: %w", i, err)
		}
	}
	return nil
}
