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

// BigInteger is a Java BigInteger in the signed 128-bit POF range.
// It is comparable, has value semantics and is distinct from a Java Long.
// The zero value represents zero.
type BigInteger struct {
	bits [16]byte // big-endian two's complement
}

// NewBigInteger takes a copy of n, rejecting nil and out-of-range values.
func NewBigInteger(n *big.Int) (BigInteger, error) {
	var b BigInteger
	if n == nil || n.BitLen() > 128 {
		return b, fmt.Errorf("%w: expected a signed 128-bit integer", errInvalid)
	}
	if n.Sign() < 0 {
		n = new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), 128))
		if n.BitLen() != 128 {
			return b, fmt.Errorf("%w: BigInteger below -2^127", errInvalid)
		}
	} else if n.BitLen() > 127 {
		return b, fmt.Errorf("%w: BigInteger exceeds 2^127-1", errInvalid)
	}
	n.FillBytes(b.bits[:])
	return b, nil
}

// BigIntegerOf constructs a BigInteger from a signed 64-bit integer.
func BigIntegerOf(n int64) BigInteger {
	b, _ := NewBigInteger(big.NewInt(n))
	return b
}

// BigInt returns an independent copy in Go's arbitrary-precision format.
func (b BigInteger) BigInt() *big.Int {
	n := new(big.Int).SetBytes(b.bits[:])
	if b.bits[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	return n
}

func (b BigInteger) String() string { return b.BigInt().String() }

// packedInteger consumes a private copy of the coefficient.
func (w *writer) packedInteger(n *big.Int) {
	var first byte
	if n.Sign() < 0 {
		first = 0x40
		n.Not(n)
	}
	first |= byte(n.Uint64() & 0x3f)
	for n.Rsh(n, 6); n.Sign() != 0; n.Rsh(n, 7) {
		w.data = append(w.data, first|0x80)
		first = byte(n.Uint64() & 0x7f)
	}
	w.data = append(w.data, first)
}

// BigInteger and the coefficient of a decimal share POF's packed int128.
// The first octet contributes six magnitude bits. The final group may
// contribute only two more bits at shift 125.
func (r *reader) int128() (big.Int, error) {
	var n, word big.Int
	if len(r.data) == 0 {
		return n, errTruncated
	}
	first := r.data[0]
	r.data = r.data[1:]
	n.SetUint64(uint64(first & 0x3f))
	for b, shift := first, uint(6); b&0x80 != 0; shift += 7 {
		if shift >= 127 {
			return big.Int{}, errInvalid
		}
		if len(r.data) == 0 {
			return big.Int{}, errTruncated
		}
		b = r.data[0]
		r.data = r.data[1:]
		if b == 0 || (shift == 125 && b > 3) {
			return big.Int{}, errInvalid
		}
		word.SetUint64(uint64(b & 0x7f))
		n.Or(&n, word.Lsh(&word, shift))
	}
	if first&0x40 != 0 {
		n.Not(&n)
	}
	return n, nil
}
