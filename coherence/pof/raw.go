/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"fmt"
)

// RawValue owns one complete, externally framed POF value. Use it as the
// value type of a POF map or cache to forward the exact bytes without a Go
// registration for the application type. It cannot be used as a key.
// The zero value is invalid. A stored POF null is a valid two-byte frame,
// distinct from an absent entry (nil *RawValue).
type RawValue struct {
	frame []byte
}

// NewRawValue validates the envelope and wire structure using the same limits
// as the native reader. It does not construct application objects, consult a
// registry or verify schema compatibility with the server.
func NewRawValue(frame []byte) (RawValue, error) {
	if len(frame) == 0 || frame[0] != fmtExt {
		return RawValue{}, errFraming
	}
	var err error
	if len(frame) > 1 && frame[1] == identityMarker {
		_, err = readGraph(frame, true)
	} else {
		_, err = readRoot(frame[1:], nil, true)
	}
	if err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: bytes.Clone(frame)}, nil
}

// Bytes returns a copy of the framed value, including the external marker.
func (v RawValue) Bytes() []byte { return bytes.Clone(v.frame) }

// MarshalJSON prevents encoding a POF frame as an empty JSON object.
func (RawValue) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: RawValue requires POF", ErrUnsupported)
}

// UnmarshalJSON prevents accepting a JSON object as a POF frame.
func (*RawValue) UnmarshalJSON([]byte) error {
	return fmt.Errorf("%w: RawValue requires POF", ErrUnsupported)
}
