/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"encoding/json"
	"errors"

	"github.com/oracle/coherence-go-client/v2/internal/controls"
)

// Java needs a proposed Versionable to compare or increment its version.
// Freeze the exact value we check, including the result of custom marshalers.
func versionedJSON[V any](value *V) (json.RawMessage, error) {
	if !controls.Missing(*value) {
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		if string(raw) != "null" {
			return raw, nil
		}
	}
	return nil, errors.New("a versioned put requires a non-null proposed value")
}

func (p *versionedPutProcessor[V]) MarshalJSON() ([]byte, error) {
	raw, err := versionedJSON(&p.Value)
	if err != nil {
		return nil, err
	}
	type wire versionedPutProcessor[json.RawMessage]
	return json.Marshal(wire{abstractProcessor: p.abstractProcessor, Value: raw, CanInsert: p.CanInsert, RetCurrent: p.RetCurrent})
}

func (p *versionedPutAllProcessor[K, V]) MarshalJSON() ([]byte, error) {
	// Reuse putAllEntries for wire-key validation and empty-map encoding.
	entries := make([]*putAllEntry[K, json.RawMessage], len(p.Entries.Entries))
	for i, pair := range p.Entries.Entries {
		raw, err := versionedJSON(&pair.Value)
		if err != nil {
			return nil, err
		}
		entries[i] = &putAllEntry[K, json.RawMessage]{Key: pair.Key, Value: raw}
	}
	type wire versionedPutAllProcessor[K, json.RawMessage]
	return json.Marshal(wire{abstractProcessor: p.abstractProcessor, Entries: putAllEntries[K, json.RawMessage]{Entries: entries}, CanInsert: p.CanInsert, RetCurrent: p.RetCurrent})
}
