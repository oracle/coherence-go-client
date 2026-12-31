/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package localscalar defines exact scalar semantics for detached local rows.
package localscalar

import (
	"cmp"
	"slices"
	"unicode/utf16"
	"unicode/utf8"
)

// Value excludes defined scalar types, mixed numeric widths and floating-point values.
type Value interface {
	bool | int8 | int16 | int32 | int64 | string
}

// Valid rejects strings that cannot represent a Java string losslessly.
func Valid[V Value](v V) bool {
	s, ok := any(v).(string)
	return !ok || utf8.ValidString(s)
}

// Compare uses Java Boolean and UTF-16 String ordering and exact signed integers.
func Compare[V Value](a, b V) int {
	switch x := any(a).(type) {
	case bool:
		y := any(b).(bool)
		if x == y {
			return 0
		}
		if x {
			return 1
		}
		return -1
	case int8:
		return cmp.Compare(x, any(b).(int8))
	case int16:
		return cmp.Compare(x, any(b).(int16))
	case int32:
		return cmp.Compare(x, any(b).(int32))
	case int64:
		return cmp.Compare(x, any(b).(int64))
	case string:
		return slices.Compare(utf16.Encode([]rune(x)), utf16.Encode([]rune(any(b).(string))))
	default:
		panic("unreachable local scalar type")
	}
}
