/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// AggregatePlan reads result metadata without invoking application bindings.
func AggregatePlan(frame []byte) (*ctl.Aggregate, error) {
	v, err := unmarshalFramed(frame)
	if err != nil {
		return nil, err
	}
	return aggregatePlan(v, 0)
}

func aggregateField(o object, index int32) any {
	for _, f := range o.fields {
		if f.index == index {
			return f.value
		}
	}
	return nil
}

func aggregatePlan(v any, depth int) (*ctl.Aggregate, error) {
	if depth >= maxDepth {
		return nil, errLimit
	}
	o, ok := v.(object)
	if !ok {
		return nil, fmt.Errorf("%w: expected aggregate control", errInvalid)
	}
	p := &ctl.Aggregate{}
	switch o.typeID {
	case 39:
		child, err := aggregatePlan(aggregateField(o, 10), depth+1)
		if err == nil && child != nil && child.Kind == "record" {
			err = fmt.Errorf("QueryRecorder must be standalone")
		}
		return child, err
	case 26:
		p.Kind = "composite"
		parts, ok := aggregateField(o, 0).(ObjectArray)
		if !ok || len(parts) == 0 {
			return nil, errInvalid
		}
		p.Parts = make([]*ctl.Aggregate, len(parts))
		for i, part := range parts {
			var err error
			if p.Parts[i], err = aggregatePlan(part, depth+1); err != nil {
				return nil, err
			}
		}
	case 34:
		p.Kind = "group"
		var err error
		if p.Child, err = aggregatePlan(aggregateField(o, 1), depth+1); err != nil {
			return nil, err
		}
		if e, ok := aggregateField(o, 0).(object); ok && e.typeID == 54 {
			parts, ok := aggregateField(e, 0).(ObjectArray)
			if !ok || len(parts) == 0 {
				return nil, errInvalid
			}
			p.Width = len(parts)
		}
	case 250:
		p.Kind = "reducer"
	case 29:
		p.Kind = "list"
	case 252, 925:
		p.Kind = "top"
		if o.typeID == 925 {
			p.Kind = "list"
		}
		n := aggregateField(o, 3)
		switch n := n.(type) {
		case int32:
			p.Limit = int(n)
		case compactInt:
			p.Limit = int(n)
		}
		if p.Limit <= 0 {
			return nil, errInvalid
		}
	case 251:
		p.Kind, p.Mode = "record", "EXPLAIN"
		v := aggregateField(o, 0)
		if v == int32(1) || v == compactInt(1) {
			p.Mode = "TRACE"
		} else if v != nil && v != int32(0) && v != compactInt(0) {
			return nil, errInvalid
		}
	default:
		return nil, nil
	}
	return p, nil
}

// ValidateAggregateResult checks every known container and reducer key before
// any result value or registered application record is decoded.
func ValidateAggregateResult(frame []byte, plan *ctl.Aggregate, allowed map[string]struct{}) error {
	if plan == nil {
		return nil
	}
	if len(frame) == 0 || frame[0] != fmtExt {
		return errFraming
	}
	if len(frame)-1 > maxBytes {
		return errLimit
	}
	r := reader{data: frame[1:], validateOnly: true}
	r.remaining = maxItems - 1
	seen := make(map[*ctl.Aggregate]map[string]struct{})
	if err := r.aggregateResult(plan, allowed, seen, 0); err != nil {
		return err
	}
	if len(r.data) != 0 {
		return errInvalid
	}
	return nil
}

func (r *reader) aggregateResult(p *ctl.Aggregate, allowed map[string]struct{}, seen map[*ctl.Aggregate]map[string]struct{}, depth int) error {
	if p == nil || p.Kind == "record" {
		_, err := r.value(depth)
		return err
	}
	if depth >= maxDepth {
		return errLimit
	}
	id, err := r.int32()
	if err != nil {
		return err
	}
	switch p.Kind {
	case "composite", "list", "top":
		if p.Kind == "list" && id == vEmptyCollection {
			return nil
		}
		if p.Kind == "list" && id == 11 {
			return r.emptyAggregateObject()
		}
		want := int32(tCollection)
		if p.Kind == "top" {
			want = tArray
		}
		if id != want {
			return fmt.Errorf("%w: expected %s aggregate sequence", errInvalid, p.Kind)
		}
		n, err := r.count(1)
		if err != nil {
			return err
		}
		if p.Kind == "composite" && n != len(p.Parts) || p.Limit > 0 && n > p.Limit {
			return fmt.Errorf("%w: aggregate result count", errInvalid)
		}
		for i := range n {
			var child *ctl.Aggregate
			if p.Kind == "composite" {
				child = p.Parts[i]
			}
			if err = r.aggregateResult(child, allowed, seen, depth+1); err != nil {
				return err
			}
		}
		return nil
	case "group", "reducer":
		if id == 17 {
			return r.emptyAggregateObject()
		}
		if id != tMap {
			return fmt.Errorf("%w: expected aggregate map", errInvalid)
		}
		n, err := r.count(2)
		if err != nil {
			return err
		}
		for range n {
			start := r.data
			if p.Width > 0 {
				err = r.aggregateTuple(p.Width, depth+1)
			} else {
				_, err = r.value(depth + 1)
			}
			if err != nil {
				return err
			}
			if p.Kind == "reducer" {
				key := string(start[:len(start)-len(r.data)])
				if _, ok := allowed[key]; allowed != nil && !ok {
					return fmt.Errorf("%w: unexpected reducer key", ErrUnsupported)
				}
				if seen[p] == nil {
					seen[p] = make(map[string]struct{})
				}
				if _, ok := seen[p][key]; ok {
					return fmt.Errorf("%w: duplicate reducer key", ErrUnsupported)
				}
				seen[p][key] = struct{}{}
			}
			if err = r.aggregateResult(p.Child, allowed, seen, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	return errInvalid
}

func (r *reader) emptyAggregateObject() error {
	version, err := r.int32()
	if err != nil {
		return err
	}
	end, err := r.int32()
	if err != nil || version != 0 || end != -1 {
		return errInvalid
	}
	return nil
}

func (r *reader) aggregateTuple(width, depth int) error {
	id, err := r.int32()
	if err != nil || id != tCollection {
		return errInvalid
	}
	n, err := r.count(1)
	if err != nil || n != width {
		return errInvalid
	}
	for range n {
		if _, err = r.value(depth + 1); err != nil {
			return err
		}
	}
	return nil
}
