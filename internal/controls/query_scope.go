/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// JSONQueryScope describes only a known outer query selector in the final
// encoded control. Nil Keys is unrestricted; nonnil empty Keys selects none.
type JSONQueryScope struct {
	Keys            map[string]struct{}
	PartitionScoped bool
}

// ValidateJSONQuery validates one query root and captures its exact key
// identities without invoking application marshalers a second time.
func ValidateJSONQuery(data []byte) (JSONQueryScope, error) {
	var scope JSONQueryScope
	b := controlBudget(65536)
	err := b.checkScope(data, "query", 0, &scope)
	return scope, err
}

func (b *controlBudget) checkQueryScope(name, kind string, fields map[string]json.RawMessage, scope *JSONQueryScope) error {
	switch name {
	case "filter.InKeySetFilter", "filter.KeyAssociatedFilter", "filter.PartitionedFilter", "filter.LimitFilter":
		if kind != "query" {
			return fmt.Errorf("%s requires a top-level query", name)
		}
	default:
		return nil
	}
	switch name {
	case "filter.InKeySetFilter":
		var keys []json.RawMessage
		if json.Unmarshal(fields["keys"], &keys) != nil || keys == nil || len(keys) > int(*b) {
			return errors.New("InKeySetFilter requires a bounded keys array")
		}
		*b -= controlBudget(len(keys))
		ids := make(map[string]struct{}, len(keys))
		for _, key := range keys {
			id, err := jsonkey.Normalize(key)
			if err != nil {
				return fmt.Errorf("InKeySetFilter key: %w", err)
			}
			if _, exists := ids[string(id)]; exists {
				return fmt.Errorf("%w: duplicate query key", jsonkey.ErrInvalid)
			}
			ids[string(id)] = struct{}{}
		}
		if scope != nil {
			scope.Keys = ids
		}
	case "filter.KeyAssociatedFilter":
		if _, err := jsonkey.Normalize(fields["hostKey"]); err != nil {
			return fmt.Errorf("KeyAssociatedFilter anchor: %w", err)
		}
		if scope != nil {
			scope.PartitionScoped = true
		}
	case "filter.PartitionedFilter":
		if err := b.checkPartitions(fields["partitions"]); err != nil {
			return err
		}
		if scope != nil {
			scope.PartitionScoped = true
		}
	}
	return nil
}

func (b *controlBudget) checkPartitions(raw json.RawMessage) error {
	fields, err := controlFields(raw)
	if err != nil {
		return fmt.Errorf("PartitionedFilter partitions: %w", err)
	}
	var name string
	var count, marked, tail *int64
	var words []*int64
	if json.Unmarshal(fields["@class"], &name) != nil || name != "net.partition.PartitionSet" ||
		json.Unmarshal(fields["partitionCount"], &count) != nil || count == nil || *count < 1 || *count > 65535 ||
		json.Unmarshal(fields["markedCount"], &marked) != nil || marked == nil || *marked < -1 || *marked > *count ||
		json.Unmarshal(fields["tailMask"], &tail) != nil || tail == nil ||
		json.Unmarshal(fields["bits"], &words) != nil || len(words) != int((*count+63)/64) || len(words) > int(*b) {
		return errors.New("invalid JSON partition set")
	}
	*b -= controlBudget(len(words))
	expectedTail := int64(-1)
	if *count%64 != 0 {
		expectedTail = (int64(1) << uint(*count%64)) - 1
	}
	last := words[len(words)-1]
	if *tail != expectedTail || last == nil || *last & ^*tail != 0 {
		return errors.New("invalid JSON partition tail")
	}
	actual := 0
	for _, word := range words {
		if word == nil {
			return errors.New("invalid JSON partition word")
		}
		actual += bits.OnesCount64(uint64(*word))
	}
	// PartitionSet uses -1 when its cached cardinality needs recomputing.
	if *marked >= 0 && int64(actual) != *marked {
		return errors.New("invalid JSON marked partition count")
	}
	return nil
}
