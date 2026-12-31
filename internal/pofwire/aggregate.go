/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofwire

// Aggregate is the result contract of an already encoded request. It owns
// only structural metadata; no caller controls or application operands remain.
// A nil plan leaves an unknown application aggregate's result opaque.
type Aggregate struct {
	Kind  string
	Parts []*Aggregate
	Child *Aggregate
	Limit int
	Width int
	Mode  string
}
