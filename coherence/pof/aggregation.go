/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"math/big"
	"reflect"
)

// Decimal preserves the coefficient and scale of a Java BigDecimal result.
// Its value is Unscaled * 10^(-Scale).
type Decimal struct {
	Unscaled big.Int
	Scale    int32
}

// Rat converts the result exactly to the type used by Sum and Average.
func (d Decimal) Rat() big.Rat {
	var r big.Rat
	power := big.NewInt(int64(d.Scale))
	factor := new(big.Int).Exp(big.NewInt(10), power.Abs(power), nil)
	if d.Scale < 0 {
		r.SetInt(factor.Mul(&d.Unscaled, factor))
	} else {
		r.SetFrac(&d.Unscaled, factor)
	}
	return r
}

// ResultArray represents Java Object[] in aggregation and processor results.
// A Java collection is returned as []any.
type ResultArray []any

// ResultMap preserves entry order, null keys and distinct boxed key types.
type ResultMap []struct{ Key, Value any }

// DecodeAggregation accepts the extra wire forms returned by Java aggregators.
// This does not change the supported cache key or value encodings.
func (c *Codec) DecodeAggregation(data []byte) (any, error) {
	v, err := c.decodeResult(data)
	if err != nil {
		return nil, err
	}
	return as[any](v)
}

// Aggregators and entry processors share the same result shapes, including
// Java Object[] with heterogeneous elements and nested portable records.
func (c *Codec) decodeResult(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] != fmtExt {
		return nil, errFraming
	}
	r := reader{data: data[1:], codec: c, operationResult: true}
	v, err := r.root()
	if err != nil {
		return nil, err
	}
	// At the root let the requested result type supply the width of a
	// compact integer. Nested heterogeneous results use Java Integer.
	if _, ok := v.(compactInt); ok {
		return v, nil
	}
	value, err := c.resultValue(v)
	if err != nil {
		return nil, err
	}
	return value, nil
}

func (c *Codec) resultValue(v any) (any, error) {
	switch x := v.(type) {
	case object:
		// NullImplementation's empty set and map are fieldless version-zero objects.
		if x.typeID == 11 || x.typeID == 17 {
			if x.version != 0 || len(x.fields) != 0 {
				return nil, errInvalid
			}
			if x.typeID == 11 {
				return []any{}, nil
			}
			return ResultMap{}, nil
		}
		return c.readObject(x, reflect.TypeFor[any]())
	case compactInt:
		return int32(x), nil
	case ResultArray:
		return x, c.resultItems(x)
	case []any:
		return x, c.resultItems(x)
	case orderedMap:
		entries := make(ResultMap, len(x))
		for i, pair := range x {
			key, err := c.resultValue(pair.key)
			if err != nil {
				return nil, err
			}
			value, err := c.resultValue(pair.value)
			if err != nil {
				return nil, err
			}
			entries[i].Key, entries[i].Value = key, value
		}
		return entries, nil
	}
	return v, nil
}

func (c *Codec) resultItems(items []any) error {
	for i, v := range items {
		item, err := c.resultValue(v)
		if err != nil {
			return err
		}
		items[i] = item
	}
	return nil
}

// A POF decimal stores a packed signed integer followed by a packed scale.
// Bound the unscaled value before creating a rational or allocating powers of ten.
func (r *reader) decimal(tag int32) (Decimal, error) {
	digits, maximum := 7, int32(96)
	switch tag {
	case tDecimal64:
		digits, maximum = 16, 384
	case tDecimal128:
		digits, maximum = 34, 6144
	}
	var d Decimal
	if len(r.data) == 0 {
		return d, errTruncated
	}
	first := r.data[0]
	r.data = r.data[1:]
	d.Unscaled.SetUint64(uint64(first & 0x3f))
	var word big.Int
	for b, shift := first, uint(6); b&0x80 != 0; shift += 7 {
		// 10^34 fits in 113 bits.
		if shift >= 113 {
			return Decimal{}, errInvalid
		}
		if len(r.data) == 0 {
			return Decimal{}, errTruncated
		}
		b = r.data[0]
		r.data = r.data[1:]
		if b == 0 {
			return Decimal{}, errInvalid
		}
		word.SetUint64(uint64(b & 0x7f))
		d.Unscaled.Or(&d.Unscaled, word.Lsh(&word, shift))
	}
	if first&0x40 != 0 {
		d.Unscaled.Not(&d.Unscaled)
	}
	if len(word.Abs(&d.Unscaled).Text(10)) > digits {
		return Decimal{}, errInvalid
	}
	scale, err := r.int32()
	if err != nil {
		return Decimal{}, err
	}
	if scale < 1-maximum || scale > maximum {
		return Decimal{}, errInvalid
	}
	d.Scale = scale
	return d, nil
}
