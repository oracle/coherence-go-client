/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"bytes"
	"encoding/json"

	"github.com/oracle/coherence-go-client/v2/internal/jsonresult"
)

type jsonEntry struct {
	Type  string          `json:"@type"`
	Key   json.RawMessage `json:"key"`
	Value json.RawMessage `json:"value"`
}

func field(raw json.RawMessage, dest any) error {
	if len(raw) == 0 {
		return nil
	}
	return jsonresult.Decode(raw, dest)
}

// UnmarshalJSON applies the child decoder inside each group or reduction.
func (e *Entry[K, V]) UnmarshalJSON(data []byte) error {
	var raw jsonEntry
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	result := Entry[K, V]{Type: raw.Type}
	if err := field(raw.Key, &result.Key); err != nil {
		return err
	}
	if err := field(raw.Value, &result.Value); err != nil {
		return err
	}
	*e = result
	return nil
}

// UnmarshalJSON keeps tuple key numbers exact and decodes the child result.
func (e *TupleGroup[T]) UnmarshalJSON(data []byte) error {
	var raw jsonEntry
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var result TupleGroup[T]
	decoder := json.NewDecoder(bytes.NewReader(raw.Key))
	decoder.UseNumber()
	if err := decoder.Decode(&result.Key); err != nil {
		return err
	}
	if err := field(raw.Value, &result.Value); err != nil {
		return err
	}
	*e = result
	return nil
}
