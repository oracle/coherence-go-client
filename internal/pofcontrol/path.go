/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofcontrol

import (
	"math"
	"slices"
)

// Path is the SimplePofPath shared by PofExtractor and PofUpdater.
type Path struct{ indexes []int32 }

// NewPath retains a bounded copy. Invalid paths fail at control serialization,
// including when embedded in another control.
func NewPath(indexes []int32) Path {
	if len(indexes) == 0 || len(indexes) > 64 {
		return Path{}
	}
	for _, n := range indexes {
		// PofBufferReader reserves MaxInt32 as its end marker.
		if n < 0 || n == math.MaxInt32 {
			return Path{}
		}
	}
	return Path{slices.Clone(indexes)}
}

func (p Path) POFControl() Object {
	if len(p.indexes) == 0 {
		return Object{}
	}
	return New(140, p.indexes)
}
