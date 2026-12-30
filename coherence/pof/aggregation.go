/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"math/big"
	"reflect"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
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
	return c.DecodeReduction(data, nil)
}

// DecodeReduction uses the aggregate binding to distinguish cache keys from
// group labels and maps returned as ordinary values.
func (c *Codec) DecodeReduction(data []byte, plan *ctl.Reduction) (any, error) {
	v, err := c.decodePlanned(data, plan)
	if err != nil {
		return nil, err
	}
	return as[any](v)
}

// Aggregators and entry processors share the same result shapes, including
// Java Object[] with heterogeneous elements and nested portable records.
func (c *Codec) decodeResult(data []byte) (any, error) {
	return c.decodePlanned(data, nil)
}

func (c *Codec) decodePlanned(data []byte, plan *ctl.Reduction) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] != fmtExt {
		return nil, errFraming
	}
	r := reader{data: data[1:], codec: c, operationResult: true, reduction: plan}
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
	case BigDecimal:
		return Decimal{Unscaled: *x.Unscaled.BigInt(), Scale: x.Scale}, nil
	case ObjectArray:
		return ResultArray(x), c.resultItems(x)
	case SparseArray:
		for i, field := range x.Entries {
			value, err := c.resultValue(field.Value)
			if err != nil {
				return nil, err
			}
			x.Entries[i].Value = value
		}
		return x, nil
	case UniformMap:
		if x.ValueType == 0 {
			for i, entry := range x.Entries {
				value, err := c.resultValue(entry.Value)
				if err != nil {
					return nil, err
				}
				x.Entries[i].Value = value
			}
		}
		return x, nil
	case []any:
		return x, c.resultItems(x)
	case Map:
		entries := make(ResultMap, len(x))
		for i, pair := range x {
			key, err := c.resultValue(pair.Key)
			if err != nil {
				return nil, err
			}
			value, err := c.resultValue(pair.Value)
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

// These readers descend only through aggregate containers on a path to
// a reducer. Other children use ordinary operation-result decoding.
func (r *reader) resultSequence(depth int, parts []*ctl.Reduction) (any, error) {
	n, err := r.count(1)
	if err != nil {
		return nil, err
	}
	if n != len(parts) {
		return nil, errInvalid
	}
	items := make([]any, n)
	for i, part := range parts {
		r.reduction = part
		items[i], err = r.value(depth + 1)
		if err != nil {
			return nil, err
		}
	}
	return items, nil
}

func (r *reader) resultMapping(depth int, plan *ctl.Reduction) (any, error) {
	n, err := r.count(2)
	if err != nil {
		return nil, err
	}
	entries := make(Map, n)
	for i := range entries {
		if plan.Key != nil {
			start := r.data
			entries[i].Key, err = r.entryKey(depth + 1)
			if err == nil {
				err = plan.Key(entries[i].Key, start[:len(start)-len(r.data)])
			}
		} else {
			entries[i].Key, err = r.value(depth + 1)
		}
		if err != nil {
			return nil, err
		}
		r.reduction = plan.Group
		entries[i].Value, err = r.value(depth + 1)
		if err != nil {
			return nil, err
		}
	}
	return entries, nil
}
