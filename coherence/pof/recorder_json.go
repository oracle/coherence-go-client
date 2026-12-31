/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"encoding/json"
	"fmt"
)

// DecodeJSONQueryRecord checks the same partition invariants as the portable
// decoder. Read signed words directly, including those outside float64's
// exact integer range. A null word must not silently become a zero bit mask.
func DecodeJSONQueryRecord(data []byte) (*QueryRecord, error) {
	var plan QueryRecord
	var raw struct {
		Type struct {
			Enum string `json:"enum"`
		} `json:"type"`
		Results []struct {
			PartitionSet struct {
				Count int32    `json:"partitionCount"`
				Bits  []*int64 `json:"bits"`
			} `json:"partitionSet"`
			Steps []QueryStep `json:"steps"`
		} `json:"results"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if (raw.Type.Enum != "EXPLAIN" && raw.Type.Enum != "TRACE") || raw.Results == nil {
		return nil, fmt.Errorf("%w: query record type or results", errInvalid)
	}
	if len(raw.Results) > maxItems {
		return nil, errLimit
	}
	plan.Type.Enum = raw.Type.Enum
	plan.Results = make([]QueryPartial, len(raw.Results))
	var masks partitionMasks
	for i, part := range raw.Results {
		set := part.PartitionSet
		mask, err := masks.jsonMask(set.Count, set.Bits)
		if err != nil {
			return nil, err
		}
		plan.Results[i] = QueryPartial{mask, part.Steps}
	}
	return &plan, nil
}

func (m *partitionMasks) jsonMask(count int32, bits []*int64) (PartitionSet, error) {
	n, err := m.size(count)
	if err != nil {
		return PartitionSet{}, err
	}
	if len(bits) == 0 {
		return PartitionSet{PartitionCount: count}, nil
	}
	if len(bits) != n {
		return PartitionSet{}, fmt.Errorf("%w: partition mask length", errInvalid)
	}
	m.words += n
	if m.words > maxItems {
		return PartitionSet{}, errLimit
	}
	words := make([]int64, n)
	for i, word := range bits {
		if word == nil {
			return PartitionSet{}, fmt.Errorf("%w: null partition word", errInvalid)
		}
		words[i] = *word
	}
	return m.merge(count, words)
}
