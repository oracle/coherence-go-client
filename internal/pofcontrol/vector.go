/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofcontrol

import (
	"reflect"
	"strings"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// VectorExtractor accepts a single vector, either the entry itself or
// a property path. MultiExtractor returns a projection, not a vector.
func VectorExtractor(v any) (id int32, ok bool) {
	e, ok := v.(ctl.Encoder)
	if !ok || (reflect.ValueOf(e).Kind() == reflect.Pointer && reflect.ValueOf(e).IsNil()) {
		return 0, false
	}
	o := e.POFControl()
	if o.ID == 52 {
		return o.ID, len(o.Fields) == 0
	} // IdentityExtractor
	if len(o.Fields) != 1 {
		return 0, false
	}
	switch o.ID {
	case 192: // UniversalExtractor
		name, valid := o.Fields[0].(string)
		return o.ID, valid && strings.TrimSpace(name) != "" && !strings.ContainsAny(name, "(),.")
	case 50: // ChainedExtractor
		parts, valid := o.Fields[0].(ctl.Array)
		if !valid || len(parts) == 0 {
			return 0, false
		}
		for _, part := range parts {
			if _, ok := VectorExtractor(part.Value); !ok {
				return 0, false
			}
		}
		return o.ID, true
	}
	return 0, false
}
