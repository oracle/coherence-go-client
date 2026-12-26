/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

// The first byte carries six magnitude bits, a complement flag, and a
// continuation flag. Subsequent bytes carry seven bits each. Complementing
// a negative number also handles the minimum signed value without overflow.
func appendPacked(dst []byte, x int64) []byte {
	var first byte
	if x < 0 {
		first = 0x40
		x = ^x
	}
	first |= byte(x & 0x3f)
	x >>= 6
	for x != 0 {
		dst = append(dst, first|0x80)
		first = byte(x & 0x7f)
		x >>= 7
	}
	return append(dst, first)
}

func (r *reader) packed(width uint) (int64, error) {
	if len(r.data) == 0 {
		return 0, errTruncated
	}
	first := r.data[0]
	r.data = r.data[1:]
	x := uint64(first & 0x3f)
	for c, shift := first, uint(6); c&0x80 != 0; shift += 7 {
		if shift >= width-1 {
			return 0, errInvalid
		}
		if len(r.data) == 0 {
			return 0, errTruncated
		}
		c = r.data[0]
		r.data = r.data[1:]
		bits := uint64(c & 0x7f)
		if bits >= uint64(1)<<(width-1-shift) || c == 0 {
			return 0, errInvalid
		}
		x |= bits << shift
	}
	if first&0x40 != 0 {
		return ^int64(x), nil
	}
	return int64(x), nil
}

func (r *reader) int32() (int32, error) {
	x, err := r.packed(32)
	return int32(x), err
}
