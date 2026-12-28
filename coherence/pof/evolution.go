/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math"
)

// Evolution carries a portable record's data version and validated, opaque
// future properties. Keep it in a value field and copy it with the record.
// Its zero value represents a new record.
type Evolution struct {
	typeID, version, lastIndex, dataVersion int32
	raw                                     string
	items, depth                            int
}

// DataVersion reports the version originally read, or zero for a new value.
func (e Evolution) DataVersion() int32 { return e.dataVersion }

var errMissingEvolution = fmt.Errorf("%w: missing evolution state", errInvalid)

// RegisterEvolvable registers a classic POF struct with an append-only schema.
// lastIndex is the highest property index known to this implementation, even
// when omitted on the wire. state must return the address of an Evolution
// field in its argument. Copy that field when editing the record. Properties
// above lastIndex are validated and retained byte for byte. Unknown wire
// forms fail decoding. See Register for type and version requirements.
func RegisterEvolvable[T any](registry *Registry, id, version, lastIndex int32, write func(*Writer, T), read func(*Reader) T, state func(*T) *Evolution) error {
	if write == nil || read == nil || state == nil || lastIndex < 0 || lastIndex == math.MaxInt32 {
		return fmt.Errorf("%w: invalid evolution mapping for type %d", errInvalid, id)
	}
	writeRecord := func(w *Writer, v T) {
		write(w, v)
		if w.err == nil {
			w.err = w.restore(state(&v), lastIndex)
		}
	}
	readRecord := func(r *Reader) T {
		v := read(r)
		if r.err != nil {
			return v
		}
		if dst := state(&v); dst != nil {
			*dst = r.obj.evolution
		} else {
			r.err = errMissingEvolution
		}
		return v
	}
	return register(registry, id, version, lastIndex, false, writeRecord, readRecord)
}

func (w *Writer) restore(e *Evolution, lastIndex int32) error {
	if e == nil {
		return errMissingEvolution
	}
	if w.next > int64(lastIndex)+1 {
		return fmt.Errorf("%w: property exceeds schema index %d", errInvalid, lastIndex)
	}
	if e.typeID == 0 {
		return nil
	}
	if e.typeID != w.obj.typeID || e.version != w.obj.version || e.lastIndex != lastIndex {
		return fmt.Errorf("%w: evolution state belongs to a different schema", errInvalid)
	}
	w.obj.version = max(w.obj.version, e.dataVersion)
	w.obj.evolution = *e
	return nil
}
