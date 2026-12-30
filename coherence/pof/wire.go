/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package pof implements the native Coherence Portable Object Format wire
// primitives and typed serializers. A session explicitly selects POF.
package pof

import (
	"errors"
	"fmt"
)

// PofConstants uses packed signed type identifiers. Non-negative identifiers
// introduce a versioned object with indexed properties and a -1 terminator.
const (
	tInt16              = -1
	tInt32              = -2
	tInt64              = -3
	tInt128             = -4
	tFloat32            = -5
	tFloat64            = -6
	tFloat128           = -7
	tDecimal32          = -8
	tDecimal64          = -9
	tDecimal128         = -10
	tBoolean            = -11
	tOctet              = -12
	tOctetString        = -13
	tChar               = -14
	tString             = -15
	tDate               = -16
	tYearMonthInterval  = -17
	tTime               = -18
	tTimeInterval       = -19
	tTimestamp          = -20
	tDayTimeInterval    = -21
	tCollection         = -22
	tUniformCollection  = -23
	tArray              = -24
	tUniformArray       = -25
	tSparseArray        = -26
	tUniformSparseArray = -27
	tMap                = -28
	tUniformKeysMap     = -29
	tUniformMap         = -30
	vFalse              = -33
	vTrue               = -34
	vEmptyString        = -35
	vEmptyCollection    = -36
	vNull               = -37
	vPosInfinity        = -38
	vNegInfinity        = -39
	vNaN                = -40
	vNegOne             = -41
	vZero               = -42
	vTwentyTwo          = -64

	fmtExt   = 0x15
	maxBytes = 16 << 20
	maxItems = 1 << 16
	maxDepth = 64
)

var (
	errFraming   = errors.New("invalid external POF framing")
	errTruncated = errors.New("truncated POF value")
	errInvalid   = errors.New("malformed POF value")
	errLimit     = errors.New("POF limit exceeded")
	// ErrUnsupported indicates a wire form or Go type without a supported mapping.
	ErrUnsupported = errors.New("unsupported POF form")
)

type property struct {
	index int32
	value any
}
type object struct {
	typeID, version int32
	fields          []property
	evolution       Evolution
}

// Only properties written as primitive booleans request the compact form.
// Boolean objects at the root retain their explicit type tag.
type compactBool bool

// Java's tiny integer tags carry no width. Keep them distinct from
// explicitly typed Integer until the application supplies a property type.
type compactInt int32

func marshalFramed(value any) ([]byte, error) {
	return marshalFramedWithCodec(value, nil)
}

func marshalFramedWithCodec(value any, codec *Codec) ([]byte, error) {
	root, err := marshalRawWithCodec(value, codec)
	if err != nil {
		return nil, err
	}
	framed := make([]byte, len(root)+1)
	framed[0] = fmtExt
	copy(framed[1:], root)
	return framed, nil
}

func unmarshalFramed(data []byte) (any, error) {
	return decodeFramed(data, nil)
}

func decodeFramed(data []byte, codec *Codec) (any, error) {
	if len(data) == 0 || data[0] != fmtExt {
		return nil, errFraming
	}
	root := data[1:]
	value, err := decodeRaw(root, codec)
	// 0x15 is also the valid type ID of BigDecimalMax. Only diagnose an
	// extra envelope after the complete root has failed structural validation.
	if err != nil && len(root) > 1 && root[0] == fmtExt && len(root) <= maxBytes {
		if _, again := unmarshalRaw(root[1:]); again == nil {
			return nil, errFraming
		}
	}
	return value, err
}

type budget struct{ remaining int }

func (b *budget) consume(n int) error {
	if n < 0 {
		return errInvalid
	}
	if n > b.remaining {
		return errLimit
	}
	b.remaining -= n
	return nil
}

// UnsupportedTypeError identifies the POF type ID that could not be decoded.
type UnsupportedTypeError struct{ ID int32 }

func (e *UnsupportedTypeError) Error() string { return fmt.Sprintf("unsupported POF type %d", e.ID) }
func (e *UnsupportedTypeError) Unwrap() error { return ErrUnsupported }
