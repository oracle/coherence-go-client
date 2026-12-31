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
	"reflect"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// ValidateJSONResult verifies the original cache keys in a decoded reduction.
// Group keys are labels and can be null. A composite's children are dynamic,
// so the result type alone cannot distinguish these two wire-identical maps.
func ValidateJSONResult(a any, raw []byte, result any) error {
	return ValidateSelectedJSONResult(a, raw, result, nil)
}

// ValidateSelectedJSONResult restricts reducer keys to canonical JSON tokens.
// A nil set allows any key. Omitted rows are valid.
func ValidateSelectedJSONResult(a any, raw []byte, result any, allowed map[string]struct{}) error {
	if check := jsonCheck(a); check != nil {
		return check(raw, result, allowed)
	}
	return nil
}

type resultCheck func([]byte, any, map[string]struct{}) error

// One set per reducer, shared across its groups. Independent composite
// children may legitimately return the same key.
type returnedKeys map[string]struct{}

func (seen returnedKeys) add(wire []byte, allowed map[string]struct{}, cause error) error {
	id := string(wire)
	if _, ok := allowed[id]; allowed != nil && !ok {
		return fmt.Errorf("%w: unexpected reducer key", cause)
	}
	if _, ok := seen[id]; ok {
		return fmt.Errorf("%w: duplicate reducer key", cause)
	}
	seen[id] = struct{}{}
	return nil
}

func jsonCheck(a any) resultCheck {
	if part, ok := a.(interface{ jsonCheck() resultCheck }); ok {
		return part.jsonCheck()
	}
	return nil
}

func (*projection[K, V]) jsonCheck() resultCheck              { return checkReduction[K]() }
func (*reducerAggregator[K]) jsonCheck() resultCheck          { return checkReduction[K]() }
func (p *priorityAggregator[R]) jsonCheck() resultCheck       { return jsonCheck(p.Aggregator) }
func (g *groupByAggregatorImpl[G, T]) jsonCheck() resultCheck { return checkGroups(g.Agg, 0) }
func (g *tupleAggregator[T]) jsonCheck() resultCheck          { return checkGroups(g.Aggregator, g.width) }

func (c *orderedComposite) jsonCheck() resultCheck {
	var checks map[int]resultCheck
	for i, child := range c.Aggregators {
		if check := jsonCheck(child); check != nil {
			if checks == nil {
				checks = make(map[int]resultCheck)
			}
			checks[i] = check
		}
	}
	return func(data []byte, result any, allowed map[string]struct{}) error {
		var raw []json.RawMessage
		values, ok := result.([]any)
		if !ok || json.Unmarshal(data, &raw) != nil || len(raw) != len(c.Aggregators) || len(values) != len(raw) {
			return fmt.Errorf("%w: expected %d composite results", jsonkey.ErrInvalid, len(c.Aggregators))
		}
		for i, check := range checks {
			if err := check(raw[i], values[i], allowed); err != nil {
				return err
			}
		}
		return nil
	}
}

func (a *topNAggregator[E, R]) jsonCheck() resultCheck   { return checkList(a.Results) }
func (*distinctAggregator[E, R]) jsonCheck() resultCheck { return checkList(0) }

// At the top level lists are typed slices. A composite decodes its children
// dynamically, so their element types need not match those of a typed slice.
func checkList(limit int) resultCheck {
	return func(data []byte, result any, _ map[string]struct{}) error {
		// encoding/json also accepts a base64 string for a byte slice.
		if raw := bytes.TrimSpace(data); len(raw) == 0 || raw[0] != '[' {
			return fmt.Errorf("expected a JSON aggregate array")
		}
		v := reflect.ValueOf(result)
		if v.Kind() != reflect.Slice || v.IsNil() || (limit > 0 && v.Len() > limit) {
			return fmt.Errorf("invalid aggregate list or result limit exceeded")
		}
		return nil
	}
}

func checkGroups(child any, width int) resultCheck {
	check := jsonCheck(child)
	return func(data []byte, result any, allowed map[string]struct{}) error {
		return visitRows(data, result, func(row jsonEntry, key, value any) error {
			if width > 0 {
				parts, ok := key.([]any)
				if !ok || len(parts) != width {
					return fmt.Errorf("expected a group key with %d fields", width)
				}
			}
			if check == nil {
				return nil
			}
			return check(row.Value, value, allowed)
		})
	}
}

func checkReduction[K comparable]() resultCheck {
	seen := make(returnedKeys)
	return func(data []byte, result any, allowed map[string]struct{}) error {
		return visitRows(data, result, func(row jsonEntry, key, _ any) error {
			wire, err := jsonkey.Normalize(row.Key)
			if err != nil {
				return err
			}
			if err := seen.add(wire, allowed, jsonkey.ErrInvalid); err != nil {
				return err
			}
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
	var raw struct{ Entries []*jsonEntry }
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("%w: %w", jsonkey.ErrInvalid, err)
	}
	if raw.Entries == nil {
		return fmt.Errorf("%w: expected an entries array", jsonkey.ErrInvalid)
	}
	for _, item := range raw.Entries {
		if item == nil {
			return fmt.Errorf("%w: expected an entry object", jsonkey.ErrInvalid)
		}
	}
	if rows, ok := result.(resultRows); ok && rows.rowCount() == len(raw.Entries) {
		for i, item := range raw.Entries {
			k, v := rows.row(i)
			if err := visit(*item, k, v); err != nil {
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
		if err := visit(*item, pair["key"], pair["value"]); err != nil {
			return err
		}
	}
	return nil
}
