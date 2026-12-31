/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

// Composite describes the result of a built-in processor chain. A nil
// pointer leaves a child opaque. Conditional execution can skip a chain.
type Composite struct {
	Steps    []*Composite
	Optional bool
}

// ResultOf snapshots only the ordered shapes, without retaining the
// processor, its operands, or the caller's configuration.
func ResultOf(processor any) *Composite {
	if p, ok := processor.(interface{ CompositeResult() *Composite }); ok {
		return p.CompositeResult()
	}
	return nil
}
