/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math/big"
)

// BigDecimal is an exact Java BigDecimal cache value, Unscaled * 10^(-Scale).
// Bits is 32, 64 or 128. Zero selects the smallest lossless representation on
// write. Reads always report the actual width, even for a wider encoding of zero.
type BigDecimal struct {
	Unscaled BigInteger
	Scale    int32
	Bits     int
}

type decimalFormat struct {
	tag          int32
	bits, digits int
	maxScale     int32
}

var decimalFormats = [...]decimalFormat{
	{tDecimal32, 32, 7, 96},
	{tDecimal64, 64, 16, 384},
	{tDecimal128, 128, 34, 6144},
}

func (f decimalFormat) fits(n *big.Int, scale int32) bool {
	var magnitude big.Int
	return scale >= 1-f.maxScale && scale <= f.maxScale && len(magnitude.Abs(n).Text(10)) <= f.digits
}

func (w *writer) decimal(d BigDecimal, declared UniformType) error {
	n := d.Unscaled.BigInt()
	for _, f := range decimalFormats {
		if (declared == 0 || int32(declared) == f.tag) && (d.Bits == 0 || d.Bits == f.bits) && f.fits(n, d.Scale) {
			if declared == 0 {
				w.packed(int64(f.tag))
			}
			w.packedInteger(n)
			w.packed(int64(d.Scale))
			return nil
		}
	}
	return fmt.Errorf("%w: invalid decimal width, precision or scale", errInvalid)
}

func (r *reader) decimal(tag int32) (any, error) {
	n, err := r.int128()
	if err != nil {
		return nil, err
	}
	scale, err := r.int32()
	if err != nil {
		return nil, err
	}
	for _, f := range decimalFormats {
		if f.tag == tag && f.fits(&n, scale) {
			if r.validateOnly {
				return nil, nil
			}
			unscaled, err := NewBigInteger(&n)
			return BigDecimal{Unscaled: unscaled, Scale: scale, Bits: f.bits}, err
		}
	}
	return nil, errInvalid
}
