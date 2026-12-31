/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package controls contains checks shared by request and wire builders.
package controls

import "reflect"

// Missing reports whether a required control is nil, including a typed nil.
// Values and processor operands are allowed to be null and need separate handling.
func Missing(f any) bool {
	v := reflect.ValueOf(f)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
