/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Both InKeySet and processor maps erase the key's static type. An int
// uses the same Java Integer representation as a concrete int cache.
func (w *writer) controlKey(key any) ([]byte, error) {
	if n, ok := key.(int); ok {
		return NewKeySerializer[int](w.controls).Serialize(n)
	}
	return NewKeySerializer[any](w.controls).Serialize(key)
}

// Use the session's ordinary data serializer. This keeps nested controls
// out of operands and preserves the exact registered portable representation.
func (w *writer) operand(op ctl.Operand, depth int) error {
	if w.controls == nil {
		return ErrUnsupported
	}
	if op.Versionable && !w.controls.byType[reflect.TypeOf(op.Value)].versionable {
		return fmt.Errorf("%w: %T requires a Java Versionable registration", ErrUnsupported, op.Value)
	}
	if raw, ok := op.Value.(ctl.FrozenOperand); ok {
		return w.appendRoot([]byte(raw), depth)
	}
	frame, err := NewSerializer[any](w.controls).Serialize(op.Value)
	if err != nil {
		return err
	}
	return w.appendRoot(frame[1:], depth)
}

// Map iteration order is random in Go. Sort by the canonical key frame,
// preserving boxed widths and rejecting aliases before sending any mutations.
func (w *writer) processorEntries(entries ctl.Entries, depth int) error {
	if w.controls == nil {
		return ErrUnsupported
	}
	if len(entries.Pairs) > w.remaining/2 {
		return errLimit
	}
	type pair struct {
		key   []byte
		value any
	}
	pairs := make([]pair, len(entries.Pairs))
	remaining := maxBytes - len(w.data)
	for i, entry := range entries.Pairs {
		frame, err := w.controlKey(entry.Key)
		if err != nil {
			return err
		}
		remaining -= len(frame) - 1
		if remaining < 0 {
			return errLimit
		}
		pairs[i] = pair{frame[1:], entry.Value}
	}
	slices.SortFunc(pairs, func(a, b pair) int { return bytes.Compare(a.key, b.key) })
	w.packed(tMap)
	w.packed(int64(len(pairs)))
	for i, p := range pairs {
		if i > 0 && bytes.Equal(p.key, pairs[i-1].key) {
			return fmt.Errorf("%w: duplicate processor key", ErrUnsupported)
		}
		if err := w.consume(1); err != nil {
			return err
		}
		if err := w.appendRoot(p.key, depth+1); err != nil {
			return err
		}
		if err := w.value(ctl.Operand{Value: p.value, Versionable: entries.Versionable}, depth+1); err != nil {
			return err
		}
	}
	return nil
}
