/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// ValidateJSONResult verifies the original cache keys in a decoded reduction.
// Group keys are labels and can be null. A composite's children are dynamic,
// so the result type alone cannot distinguish these two wire-identical maps.
func ValidateJSONResult(a any, raw []byte, result any) error {
	if check := keyCheck(a); check != nil {
		return check(raw, result)
	}
	return nil
}

type resultCheck func([]byte, any) error

func keyCheck(a any) resultCheck {
	if part, ok := a.(interface{ keyCheck() resultCheck }); ok {
		return part.keyCheck()
	}
	return nil
}

func (*projection[K, V]) keyCheck() resultCheck              { return checkReduction[K] }
func (*reducerAggregator[K]) keyCheck() resultCheck          { return checkReduction[K] }
func (p *priorityAggregator[R]) keyCheck() resultCheck       { return keyCheck(p.Aggregator) }
func (g *groupByAggregatorImpl[G, T]) keyCheck() resultCheck { return checkGroups(g.Agg) }
func (g *tupleAggregator[T]) keyCheck() resultCheck          { return checkGroups(g.Aggregator) }

func (c *orderedComposite) keyCheck() resultCheck {
	var checks map[int]resultCheck
	for i, child := range c.Aggregators {
		if check := keyCheck(child); check != nil {
			if checks == nil {
				checks = make(map[int]resultCheck)
			}
			checks[i] = check
		}
	}
	if len(checks) == 0 {
		return nil
	}
	return func(data []byte, result any) error {
		var raw []json.RawMessage
		values, ok := result.([]any)
		if !ok || json.Unmarshal(data, &raw) != nil || len(raw) != len(c.Aggregators) || len(values) != len(raw) {
			return jsonkey.ErrInvalid
		}
		for i, check := range checks {
			if err := check(raw[i], values[i]); err != nil {
				return err
			}
		}
		return nil
	}
}

func checkGroups(child any) resultCheck {
	check := keyCheck(child)
	if check == nil {
		return nil
	}
	return func(data []byte, result any) error {
		return visitRows(data, result, func(row jsonEntry, _, value any) error {
			return check(row.Value, value)
		})
	}
}

func checkReduction[K comparable](data []byte, result any) error {
	seen := make(map[string]bool)
	return visitRows(data, result, func(row jsonEntry, key, _ any) error {
		wire, err := jsonkey.Normalize(row.Key)
		if err != nil {
			return err
		}
		if seen[string(wire)] {
			return fmt.Errorf("%w: duplicate reducer key", jsonkey.ErrInvalid)
		}
		seen[string(wire)] = true
		// Check the actual published key, including dynamic numeric conversions.
		if err := sameKey(wire, key); err != nil {
			return err
		}
		if _, ok := key.(K); !ok {
			// Composite results erase K. Also check the declared reducer binding.
			var bound K
			if err := field("key", row.Key, &bound); err != nil {
				return fmt.Errorf("%w: %w", jsonkey.ErrInvalid, err)
			}
			return sameKey(wire, bound)
		}
		return nil
	})
}

func sameKey(wire []byte, key any) error {
	encoded, err := jsonkey.Marshal(key)
	if err != nil || !bytes.Equal(wire, encoded) {
		return jsonkey.ErrInvalid
	}
	return nil
}

type resultRows interface {
	rowCount() int
	row(int) (any, any)
}

func (r AggregationResult[K, V]) rowCount() int        { return len(r.Entries) }
func (r AggregationResult[K, V]) row(i int) (any, any) { return r.Entries[i].Key, r.Entries[i].Value }
func (r ReducerResult[K]) rowCount() int               { return len(r.Entries) }
func (r ReducerResult[K]) row(i int) (any, any)        { return r.Entries[i].Key, r.Entries[i].Value }
func (r TupleGroups[T]) rowCount() int                 { return len(r.Entries) }
func (r TupleGroups[T]) row(i int) (any, any)          { return r.Entries[i].Key, r.Entries[i].Value }

func visitRows(data []byte, result any, visit func(jsonEntry, any, any) error) error {
	var raw struct{ Entries []jsonEntry }
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("%w: %w", jsonkey.ErrInvalid, err)
	}
	if rows, ok := result.(resultRows); ok && rows.rowCount() == len(raw.Entries) {
		for i, item := range raw.Entries {
			k, v := rows.row(i)
			if err := visit(item, k, v); err != nil {
				return err
			}
		}
		return nil
	}
	// Nested maps inside heterogeneous composites use the dynamic JSON shape.
	obj, _ := result.(map[string]any)
	rows, ok := obj["entries"].([]any)
	if !ok || len(rows) != len(raw.Entries) {
		return jsonkey.ErrInvalid
	}
	for i, item := range raw.Entries {
		pair, ok := rows[i].(map[string]any)
		if !ok {
			return jsonkey.ErrInvalid
		}
		if err := visit(item, pair["key"], pair["value"]); err != nil {
			return err
		}
	}
	return nil
}
