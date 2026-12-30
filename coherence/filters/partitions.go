/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"fmt"
	"slices"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// InPartitions limits an outermost keys, entries or values query to the
// specified service partitions. Supply the configured partition count,
// not the number of members. With no IDs the selection is empty.
func InPartitions(predicate Filter, count int, ids ...int) Filter {
	if predicate == nil {
		predicate = Always()
	}
	f := &partitionedFilter{}
	f.singleFilterHolder = newSingleFilterHolder(filterPackage+"PartitionedFilter", predicate, f)
	if count < 1 || count > 65535 || len(ids) > count {
		return f
	}
	words := make([]int64, (count+63)/64)
	for _, id := range ids {
		if id < 0 || id >= count {
			return f
		}
		mask := int64(1) << uint(id%64)
		if words[id/64]&mask != 0 {
			return f
		}
		words[id/64] |= mask
	}
	tail := int64(-1)
	if count%64 != 0 {
		tail = (int64(1) << uint(count%64)) - 1
	}
	f.Partitions = &partitionMask{"net.partition.PartitionSet", words, len(ids), count, tail, nil}
	if len(ids) > 0 && len(ids) < count>>5 {
		ordered := slices.Clone(ids)
		slices.Sort(ordered)
		prev := 0
		for _, id := range ordered {
			f.Partitions.gaps = append(f.Partitions.gaps, int32(id-prev))
			prev = id
		}
	}
	return f
}

type partitionedFilter struct {
	*singleFilterHolder
	Partitions *partitionMask `json:"partitions"`
}
type partitionMask struct {
	Type           string  `json:"@class"`
	Bits           []int64 `json:"bits"`
	MarkedCount    int     `json:"markedCount"`
	PartitionCount int     `json:"partitionCount"`
	TailMask       int64   `json:"tailMask"`
	gaps           []int32
}

func (f *partitionedFilter) valid() bool {
	return f != nil && f.Partitions != nil && !restricted(f.Filter, true, 0)
}
func (f *partitionedFilter) MarshalJSON() ([]byte, error) {
	if !f.valid() {
		return nil, fmt.Errorf("InPartitions requires a service partition count, unique in-range IDs and a value predicate")
	}
	type wire partitionedFilter
	return json.Marshal((*wire)(f))
}
func (f *partitionedFilter) POFControl() ctl.Object {
	if !f.valid() {
		return ctl.Object{}
	}
	return ctl.New(202, ctl.Nested(f.Filter), ctl.Nested(f.Partitions))
}
func (p *partitionMask) POFControl() ctl.Object {
	count := ctl.PrimitiveInt(p.PartitionCount)
	switch {
	case p.MarkedCount == 0:
		return ctl.New(171, count)
	case p.MarkedCount == p.PartitionCount:
		return ctl.New(171, count, ctl.PrimitiveInt(3))
	case p.gaps != nil:
		return ctl.New(171, count, ctl.PrimitiveInt(1), p.gaps)
	default:
		return ctl.New(171, count, ctl.PrimitiveInt(2), ctl.Omit{}, p.Bits)
	}
}
