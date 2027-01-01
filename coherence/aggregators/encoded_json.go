/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

func aggregateRows(data []byte) ([]*jsonEntry, error) {
	var result struct{ Entries []*jsonEntry }
	if err := json.Unmarshal(data, &result); err != nil || result.Entries == nil {
		return nil, fmt.Errorf("expected aggregate entries array")
	}
	for _, row := range result.Entries {
		if row == nil {
			return nil, fmt.Errorf("expected aggregate entry")
		}
	}
	return result.Entries, nil
}

func aggregateItems(data []byte) ([]json.RawMessage, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(data, &items); err != nil || items == nil {
		return nil, fmt.Errorf("expected aggregate result array")
	}
	return items, nil
}

func validateWireJSON(p *ctl.Aggregate, raw []byte, allowed map[string]struct{}, seen map[*ctl.Aggregate]returnedKeys) error {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case "long", "double":
		_, err := primitiveJSON(p.Kind, raw)
		return err
	case "composite", "list", "top":
		items, err := aggregateItems(raw)
		if err != nil {
			return err
		}
		if p.Kind == "composite" {
			if len(items) != len(p.Parts) {
				return fmt.Errorf("expected %d aggregate results, got %d", len(p.Parts), len(items))
			}
			for i, child := range p.Parts {
				if err := validateWireJSON(child, items[i], allowed, seen); err != nil {
					return err
				}
			}
		}
		if p.Limit > 0 && len(items) > p.Limit {
			return fmt.Errorf("aggregate result limit exceeded")
		}
	case "group", "reducer":
		rows, err := aggregateRows(raw)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if p.Kind == "reducer" {
				key, err := jsonkey.Normalize(row.Key)
				if err != nil {
					return err
				}
				if seen[p] == nil {
					seen[p] = make(returnedKeys)
				}
				if err = seen[p].add(key, allowed, jsonkey.ErrInvalid); err != nil {
					return err
				}
			}
			if p.Width > 0 {
				parts, err := aggregateItems(row.Key)
				if err != nil || len(parts) != p.Width {
					return fmt.Errorf("expected %d group key fields", p.Width)
				}
			}
			child := row.Value
			if len(child) == 0 {
				child = []byte("null")
			}
			if err := validateWireJSON(p.Child, child, allowed, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

// Validate the key representation actually delivered to the application,
// including custom result decoders; ordinary projection values remain opaque.
func validateDecodedJSON(p *ctl.Aggregate, raw []byte, value any) error {
	if !hasReducer(p) {
		return nil
	}
	switch p.Kind {
	case "reducer":
		return visitRows(raw, value, func(row jsonEntry, key, _ any) error {
			wire, err := jsonkey.Normalize(row.Key)
			if err != nil {
				return err
			}
			return sameKey(wire, key)
		})
	case "group":
		if p.Child == nil {
			return nil
		}
		return visitRows(raw, value, func(row jsonEntry, _, child any) error {
			return validateDecodedJSON(p.Child, row.Value, child)
		})
	case "composite":
		items, err := aggregateItems(raw)
		if err != nil {
			return err
		}
		values := reflect.ValueOf(value)
		if !values.IsValid() || (values.Kind() != reflect.Array && values.Kind() != reflect.Slice) || values.Len() != len(items) {
			return fmt.Errorf("invalid decoded composite result")
		}
		for i, child := range p.Parts {
			if err = validateDecodedJSON(child, items[i], values.Index(i).Interface()); err != nil {
				return err
			}
		}
	}
	return nil
}

func hasReducer(p *ctl.Aggregate) bool {
	if p == nil {
		return false
	}
	if p.Kind == "reducer" || hasReducer(p.Child) {
		return true
	}
	for _, child := range p.Parts {
		if hasReducer(child) {
			return true
		}
	}
	return false
}
