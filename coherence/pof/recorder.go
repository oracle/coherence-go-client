/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math/bits"
)

// QueryRecord is the server's EXPLAIN or TRACE result. Each partial covers
// a disjoint set of partitions. Equivalent plans may be merged by the server.
type QueryRecord struct {
	Type struct {
		Enum string `json:"enum"`
	} `json:"type"`
	Results []QueryPartial `json:"results"`
}

// QueryPartial groups the execution steps for one partition set.
type QueryPartial struct {
	PartitionSet PartitionSet `json:"partitionSet"`
	Steps        []QueryStep  `json:"steps"`
}

// PartitionSet stores the Java mask as signed 64-bit words. A nil or empty
// Bits slice denotes an empty set. Partition zero is the low bit of word zero.
type PartitionSet struct {
	PartitionCount int32   `json:"partitionCount"`
	Bits           []int64 `json:"bits"`
}

// Partitions returns the selected partition IDs in ascending order.
func (p PartitionSet) Partitions() []int {
	var ids []int
	for i, word := range p.Bits {
		for mask := uint64(word); mask != 0; mask &= mask - 1 {
			ids = append(ids, 64*i+bits.TrailingZeros64(mask))
		}
	}
	return ids
}

// QueryStep represents an index lookup or residual scan. EXPLAIN reports
// estimates. TRACE reports actual candidate counts and elapsed milliseconds.
type QueryStep struct {
	Filter             string              `json:"filter"`
	Efficiency         int32               `json:"efficiency"`
	KeySetSizePre      int32               `json:"keySetSizePre"`
	KeySetSizePost     int32               `json:"keySetSizePost"`
	DurationMillis     int64               `json:"millis"`
	IndexLookupRecords []IndexLookupRecord `json:"indexLookupRecords"`
	SubSteps           []QueryStep         `json:"subSteps"`
}

// IndexLookupRecord describes one attempted lookup. Index is nil when
// there was no index, including when Ordered is false.
type IndexLookupRecord struct {
	Extractor string  `json:"extractor"`
	Index     *string `json:"index"`
	Ordered   bool    `json:"ordered"`
}

// DecodeQueryRecord accepts only the built-in query plan records. The
// structural reader shares the ordinary limits but has no application codec,
// even for a reply with an unexpected root or nested record.
func DecodeQueryRecord(data []byte) (*QueryRecord, error) {
	root, err := unmarshalFramed(data)
	if err != nil {
		return nil, err
	}
	fields, err := recordFields(root, 260, 2)
	if err != nil {
		return nil, err
	}
	mode, ok := fields[0].(int32)
	if !ok || (mode != 0 && mode != 1) {
		return nil, fmt.Errorf("%w: query record mode", errInvalid)
	}
	parts, ok := fields[1].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: query partials", errInvalid)
	}
	plan := &QueryRecord{Results: make([]QueryPartial, len(parts))}
	plan.Type.Enum = []string{"EXPLAIN", "TRACE"}[mode]
	var masks partitionMasks
	for i, part := range parts {
		f, err := recordFields(part, 261, 2)
		if err != nil {
			return nil, err
		}
		mask, err := masks.add(f[0])
		if err != nil {
			return nil, err
		}
		steps, err := recordSteps(f[1])
		if err != nil {
			return nil, err
		}
		plan.Results[i] = QueryPartial{mask, steps}
	}
	return plan, nil
}

type recordProperties map[int32]any

func recordFields(v any, id, n int32) (recordProperties, error) {
	obj, ok := v.(object)
	if !ok || obj.typeID != id || obj.version != 0 {
		return nil, fmt.Errorf("%w: expected query record %d version 0", errInvalid, id)
	}
	props := make(recordProperties, len(obj.fields))
	for _, f := range obj.fields {
		if f.index >= n {
			return nil, fmt.Errorf("%w: property %d on query record %d", errInvalid, f.index, id)
		}
		value := f.value
		if x, ok := value.(compactInt); ok {
			value = int32(x)
		}
		props[f.index] = value
	}
	return props, nil
}

// Primitive zeroes may be omitted. An explicit null has a different meaning.
func (p recordProperties) number(index int32) (int32, bool) {
	value, present := p[index]
	n, ok := value.(int32)
	return n, ok || !present
}

func recordSteps(value any) ([]QueryStep, error) {
	raw, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%w: query steps", errInvalid)
	}
	steps := make([]QueryStep, len(raw))
	for i, v := range raw {
		f, err := recordFields(v, 262, 7)
		if err != nil {
			return nil, err
		}
		text, validFilter := f[0].(string)
		eff, validCost := f.number(1)
		pre, validPre := f.number(2)
		post, validPost := f.number(3)
		millis, validDuration := f[4].(int64)
		if !validDuration {
			var n int32
			n, validDuration = f.number(4)
			millis = int64(n)
		}
		lookups, ok := f[5].([]any)
		if !validFilter || !validCost || !validPre || !validPost || !validDuration || !ok {
			return nil, fmt.Errorf("%w: query step fields", errInvalid)
		}
		records := make([]IndexLookupRecord, len(lookups))
		for j, lookup := range lookups {
			fields, err := recordFields(lookup, 263, 3)
			if err != nil {
				return nil, err
			}
			name, valid := fields[0].(string)
			index, hasIndex := fields[1].(string)
			ordered, flag := fields[2].(bool)
			_, present := fields[2]
			if !valid || (!hasIndex && fields[1] != nil) || (!flag && present) {
				return nil, fmt.Errorf("%w: index lookup", errInvalid)
			}
			records[j] = IndexLookupRecord{Extractor: name, Ordered: ordered}
			if hasIndex {
				records[j].Index = &index
			}
		}
		children, err := recordSteps(f[6])
		if err != nil {
			return nil, err
		}
		steps[i] = QueryStep{text, eff, pre, post, millis, records, children}
	}
	return steps, nil
}

// A short delta list or a full-set marker can expand into many words. Bound
// the aggregate allocation as well as the wire sizes and prevent overlap.
type partitionMasks struct {
	count int32
	seen  []int64
	words int
}

func (m *partitionMasks) add(v any) (PartitionSet, error) {
	var empty PartitionSet
	f, err := recordFields(v, 171, 4)
	if err != nil {
		return empty, err
	}
	count, ok := f.number(0)
	mode, valid := f.number(1)
	if !ok || !valid {
		return empty, fmt.Errorf("%w: partition count or mode", errInvalid)
	}
	n, err := m.size(count)
	if err != nil {
		return empty, err
	}
	_, hasGaps := f[2]
	_, hasBits := f[3]
	if mode == 0 && !hasGaps && !hasBits {
		return PartitionSet{PartitionCount: count}, nil
	}
	m.words += n
	if m.words > maxItems {
		return empty, errLimit
	}
	var words []int64
	switch {
	case mode == 1 && hasGaps && !hasBits:
		gaps, ok := f[2].([]int32)
		if !ok {
			return empty, fmt.Errorf("%w: expected partition gaps", errInvalid)
		}
		words = make([]int64, n)
		var pos int32
		for i, gap := range gaps {
			if gap < 0 || (gap == 0 && i > 0) || gap >= count-pos {
				return empty, fmt.Errorf("%w: partition gap", errInvalid)
			}
			pos += gap
			words[pos/64] |= 1 << uint(pos%64)
		}
	case mode == 2 && hasBits && !hasGaps:
		words, ok = f[3].([]int64)
		if !ok || len(words) != n {
			return empty, fmt.Errorf("%w: partition mask length", errInvalid)
		}
	case mode == 3 && !hasBits && !hasGaps:
		words = make([]int64, n)
		for i := range words {
			words[i] = -1
		}
		words[n-1] = int64(^uint64(0) >> uint(n*64-int(count)))
	default:
		return empty, fmt.Errorf("%w: partition mask encoding", errInvalid)
	}
	return m.merge(count, words)
}

func (m *partitionMasks) size(count int32) (int, error) {
	if count < 1 || count > maxItems || (m.count != 0 && count != m.count) {
		return 0, fmt.Errorf("%w: inconsistent partition count", errInvalid)
	}
	n := (int(count) + 63) / 64
	if m.count == 0 {
		m.count = count
		m.seen = make([]int64, n)
	}
	return n, nil
}

func (m *partitionMasks) merge(count int32, words []int64) (PartitionSet, error) {
	var empty PartitionSet
	n := len(words)
	if rem := count % 64; rem != 0 && uint64(words[n-1])>>rem != 0 {
		return empty, fmt.Errorf("%w: out-of-range partition bit", errInvalid)
	}
	for i, word := range words {
		if m.seen[i]&word != 0 {
			return empty, fmt.Errorf("%w: overlapping partition sets", errInvalid)
		}
		m.seen[i] |= word
	}
	return PartitionSet{count, words}, nil
}
