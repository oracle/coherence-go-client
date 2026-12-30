/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package pofcontrol implements bindings shared by multiple cache operations.
package pofcontrol

import (
	"math"
	"slices"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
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

func (p Path) POFControl() ctl.Object {
	if len(p.indexes) == 0 {
		return ctl.Object{}
	}
	return ctl.New(140, p.indexes)
}

// Property reports a direct, single-index property.
func (p Path) Property() (int32, bool) {
	if len(p.indexes) != 1 {
		return 0, false
	}
	return p.indexes[0], true
}
