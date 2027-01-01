/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

const pofNullByte = 0x64

// Construct stock coherence-pof-config.xml processors from already frozen
// operands. The serializer marker belongs to the root, never to a property.
func object(id int64, properties ...[]byte) []byte {
	m := message{external}
	m.ints(id, 0)
	for i, p := range properties {
		m.ints(int64(i))
		m = append(m, p[1:]...)
	}
	m.ints(-1)
	return m
}

func expiryMillis(n int64) []byte {
	m := message{external}
	m.ints(pofInt64, n)
	return m
}

func (h *Handle) putAllExpiring(ctx context.Context, rows []Pair, ttl int64) error {
	entries := message{external}
	entries.ints(pofMap, int64(len(rows)))
	keys := make([][]byte, len(rows))
	for i, row := range rows {
		keys[i] = row.Key
		entries = append(entries, row.Key[1:]...)
		entries = append(entries, row.Value[1:]...)
		if len(entries) > maxFrame {
			return errWire
		}
	}
	// CacheProcessors.PutAllWithExpiry.processAll deliberately omits all rows.
	return h.InvokeAll(ctx, keys, nil, object(493, entries, expiryMillis(ttl)), func([]byte, []byte) error {
		return fmt.Errorf("%w: unexpected expiry result", ErrUncertain)
	})
}

func (h *Handle) PutIfAbsent(ctx context.Context, key, value []byte, ttl int64) ([]byte, error) {
	if ttl == 0 {
		return h.Invoke(ctx, key, object(475, value))
	}
	// Match Map.putIfAbsent: mapped null also admits the write. Return the
	// original value and condition the write inside one atomic invocation.
	identity := object(52)
	read := object(95, identity)
	write := object(91, object(74, identity), object(473, value, expiryMillis(ttl)))
	children := message{external}
	children.ints(pofArray, 2)
	children = append(children, read[1:]...)
	children = append(children, write[1:]...)
	result, err := h.Invoke(ctx, key, object(90, children))
	if err != nil {
		return nil, err
	}
	prefix := message{external}
	prefix.ints(pofArray, 2)
	if len(result) < len(prefix)+2 || !bytes.HasPrefix(result, prefix) || result[len(result)-1] != pofNullByte {
		return nil, fmt.Errorf("%w: expected [previous, null]", ErrUncertain)
	}
	previous, err := pof.NewRawValue(append([]byte{external}, result[len(prefix):len(result)-1]...))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid previous value", ErrUncertain)
	}
	return previous.Bytes(), nil
}

func (h *Handle) Replace(ctx context.Context, key, value []byte) ([]byte, error) {
	return h.Invoke(ctx, key, object(479, value))
}

func (h *Handle) RemoveMapping(ctx context.Context, key, value []byte) (bool, error) {
	// Older RemoveValue processors conflate missing with mapped null. Guard
	// the processor with PresentFilter on the same entry, under the same lock.
	frame, err := h.Invoke(ctx, key, object(91, object(84), object(478, value)))
	if err == nil && bytes.Equal(frame, []byte{external, pofNullByte}) {
		return false, nil
	}
	return booleanResult(frame, err)
}

func (h *Handle) ReplaceMapping(ctx context.Context, key, old, value []byte) (bool, error) {
	return booleanResult(h.Invoke(ctx, key, object(480, old, value)))
}

func booleanResult(frame []byte, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	raw, err := pof.NewRawValue(frame)
	if err == nil {
		v, e := pof.Decode(raw)
		if b, ok := v.(bool); ok && e == nil {
			return b, nil
		}
	}
	return false, fmt.Errorf("%w: expected boolean", ErrUncertain)
}
