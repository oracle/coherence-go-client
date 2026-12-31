/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"reflect"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// MarshalControl encodes a supported cache operation using Java's built-in
// type IDs. Only application operands use registered types. Unsupported
// controls never fall back to application data or JSON.
func (c *Codec) MarshalControl(value any) ([]byte, error) {
	if c == nil {
		c = NewCodec(nil)
	}
	w := writer{codec: c, controls: c, budget: budget{remaining: maxItems}}
	if err := w.value(ctl.Nested(value), 0); err != nil {
		return nil, err
	}
	return append([]byte{fmtExt}, w.data...), nil
}

func (w *writer) control(value any, depth int) error {
	if frozen, ok := value.(interface{ FrozenPredicate() ctl.Frozen }); ok {
		// The caller already charged the child item.
		return w.appendRoot([]byte(frozen.FrozenPredicate()), depth)
	}
	e, ok := value.(ctl.Encoder)
	if !ok || w.controls == nil || (reflect.ValueOf(e).Kind() == reflect.Pointer && reflect.ValueOf(e).IsNil()) {
		return fmt.Errorf("%w: control %T", ErrUnsupported, value)
	}
	binding := e.POFControl()
	if depth != 0 && (binding.ID == 85 || binding.ID == 88 || binding.ID == 203) {
		return fmt.Errorf("%w: event selectors must be standalone listener filters", ErrUnsupported)
	}
	if binding.ID == 202 && depth != 0 {
		return fmt.Errorf("%w: InPartitions must be the outermost filter", ErrUnsupported)
	}
	if binding.ID == 251 && depth != 0 {
		return fmt.Errorf("%w: QueryRecorder must be a standalone aggregation", ErrUnsupported)
	}
	if binding.ID == 937 && depth != 0 {
		return fmt.Errorf("%w: BinaryQuantIndex must be an index request", ErrUnsupported)
	}
	if binding.ID <= 0 {
		return fmt.Errorf("%w: control %T", ErrUnsupported, value)
	}
	obj := object{typeID: binding.ID}
	for i, v := range binding.Fields {
		// Default primitive properties are sparse. Preserve the original
		// index of each later property and keep boxed false/zero/null.
		keep := true
		switch x := v.(type) {
		case ctl.Omit:
			continue
		case ctl.PrimitiveChar:
			keep = x != 0
		case ctl.PrimitiveBool:
			v, keep = propertyValue(bool(x), false)
		case ctl.PrimitiveInt:
			v, keep = propertyValue(int32(x), false)
		case ctl.PrimitiveLong:
			v, keep = propertyValue(int64(x), false)
		}
		if !keep {
			continue
		}
		obj.fields = append(obj.fields, property{int32(i), v})
	}
	return w.object(obj, depth)
}

// Java uses writeCollection for the key set. Validate each key as a standalone
// cache key, then write its root with the enclosing writer's shared limits.
func (w *writer) controlKeys(keys ctl.Keys, depth int) error {
	if depth != 1 {
		return fmt.Errorf("%w: InKeySetFilter must be the outermost filter", ErrUnsupported)
	}
	if err := w.consume(len(keys.Values)); err != nil {
		return err
	}
	w.packed(tCollection)
	w.packed(int64(len(keys.Values)))
	seen := keys.Seen
	if seen == nil {
		seen = make(ctl.KeySet, len(keys.Values))
	}
	for _, key := range keys.Values {
		frame, err := w.controlKey(key)
		if err != nil {
			return err
		}
		if _, ok := seen[string(frame)]; ok {
			return fmt.Errorf("%w: duplicate key in InKeySetFilter", ErrUnsupported)
		}
		seen[string(frame)] = struct{}{}
		// Copy the exact root. Decoding and re-encoding could expand a
		// compact true in a portable property into a boxed Boolean.
		if err := w.appendRoot(frame[1:], depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) appendRoot(root []byte, depth int) error {
	if len(root) > maxBytes-len(w.data) {
		return errLimit
	}
	r := reader{data: root, validateOnly: true, budget: w.budget}
	if _, err := r.value(depth); err != nil {
		return err
	}
	if len(r.data) != 0 {
		return errInvalid
	}
	w.budget = r.budget
	w.data = append(w.data, root...)
	return nil
}
