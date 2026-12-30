/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofwire

// Reduction locates cache keys in an aggregate response. Group labels and
// ordinary maps have the same wire type but are not cache keys.
type Reduction struct {
	Key   func(any, []byte) error
	Group *Reduction
	Parts []*Reduction
}
