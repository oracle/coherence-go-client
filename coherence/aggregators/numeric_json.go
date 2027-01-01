/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package aggregators

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"

	"github.com/oracle/coherence-go-client/v2/internal/jsonresult"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Only known primitive result positions interpret Java's quoted nonfinite
// doubles. Application strings, reducer projections and unknown leaves do not.
func primitiveJSON(kind string, raw []byte) (any, error) {
	data := bytes.TrimSpace(raw)
	if bytes.Equal(data, []byte("null")) {
		return nil, nil
	}
	if kind == "long" {
		var n int64
		if err := json.Unmarshal(data, &n); err != nil {
			return nil, fmt.Errorf("invalid Long aggregate result: %w", err)
		}
		return n, nil
	}
	if len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return nil, err
		}
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
		return nil, fmt.Errorf("invalid Double aggregate string")
	}
	var n float64
	if err := json.Unmarshal(data, &n); err != nil {
		return nil, fmt.Errorf("invalid Double aggregate result: %w", err)
	}
	return n, nil
}

func hasPrimitiveJSON(p *ctl.Aggregate) bool {
	if p == nil {
		return false
	}
	if p.Kind == "long" || p.Kind == "double" || hasPrimitiveJSON(p.Child) {
		return true
	}
	for _, child := range p.Parts {
		if hasPrimitiveJSON(child) {
			return true
		}
	}
	return false
}

func decodeNumericJSON(p *ctl.Aggregate, raw []byte, out any) error {
	if !hasPrimitiveJSON(p) || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return jsonresult.Decode(raw, out)
	}
	// Our public grouped containers need the child plan at each value. Other
	// application codecs retain ownership of their whole result after validation.
	if p.Kind == "group" {
		if g, ok := out.(interface {
			decodeNumericGroup([]byte, *ctl.Aggregate) error
		}); ok {
			return g.decodeNumericGroup(raw, p.Child)
		}
	}
	if _, ok := out.(json.Unmarshaler); ok {
		return jsonresult.Decode(raw, out)
	}
	if _, ok := out.(encoding.TextUnmarshaler); ok {
		return jsonresult.Decode(raw, out)
	}
	v := reflect.ValueOf(out).Elem()
	if v.Kind() == reflect.Pointer {
		child := reflect.New(v.Type().Elem())
		if err := decodeNumericJSON(p, raw, child.Interface()); err != nil {
			return err
		}
		v.Set(child)
		return nil
	}
	if v.Kind() == reflect.Interface && v.Type().NumMethod() == 0 {
		result, err := dynamicNumericJSON(p, raw)
		if err == nil {
			if result == nil {
				v.SetZero()
			} else {
				v.Set(reflect.ValueOf(result))
			}
		}
		return err
	}
	switch p.Kind {
	case "long", "double":
		value, err := primitiveJSON(p.Kind, raw)
		if err != nil {
			return err
		}
		n := reflect.ValueOf(value)
		if n.Kind() != v.Kind() {
			return fmt.Errorf("primitive aggregate: expected %v destination, got %v", n.Type(), v.Type())
		}
		v.Set(n.Convert(v.Type()))
		return nil
	case "composite":
		items, err := aggregateItems(raw)
		if err != nil {
			return err
		}
		if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
			return fmt.Errorf("expected composite result destination")
		}
		if v.Kind() == reflect.Array && v.Len() != len(items) {
			return fmt.Errorf("composite result destination length differs")
		}
		result := reflect.New(v.Type()).Elem()
		if v.Kind() == reflect.Slice {
			result = reflect.MakeSlice(v.Type(), len(items), len(items))
		}
		for i, item := range items {
			if err = decodeNumericJSON(p.Parts[i], item, result.Index(i).Addr().Interface()); err != nil {
				return err
			}
		}
		v.Set(result)
		return nil
	case "group":
		if v.Kind() == reflect.Map && v.Type().Key().Kind() == reflect.String && v.Type().Elem() == reflect.TypeFor[any]() {
			value, err := dynamicNumericJSON(p, raw)
			if err == nil {
				source, ok := value.(map[string]any)
				if !ok {
					return fmt.Errorf("expected grouped result object")
				}
				result := reflect.MakeMapWithSize(v.Type(), len(source))
				for key, child := range source {
					slot := reflect.New(v.Type().Elem()).Elem()
					if child != nil {
						slot.Set(reflect.ValueOf(child))
					}
					result.SetMapIndex(reflect.ValueOf(key).Convert(v.Type().Key()), slot)
				}
				v.Set(result)
			}
			return err
		}
	}
	return jsonresult.Decode(raw, out)
}

func dynamicNumericJSON(p *ctl.Aggregate, raw []byte) (any, error) {
	if p.Kind == "long" || p.Kind == "double" {
		return primitiveJSON(p.Kind, raw)
	}
	if p.Kind == "composite" {
		items, err := aggregateItems(raw)
		if err != nil {
			return nil, err
		}
		result := make([]any, len(items))
		for i, item := range items {
			if err = decodeNumericJSON(p.Parts[i], item, &result[i]); err != nil {
				return nil, err
			}
		}
		return result, nil
	}
	var result any
	if err := jsonresult.Decode(raw, &result); err != nil {
		return nil, err
	}
	if p.Kind == "group" {
		rows, err := aggregateRows(raw)
		if err != nil {
			return nil, err
		}
		object, ok := result.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected grouped result object")
		}
		entryName, err := groupField(object, "entries")
		if err != nil {
			return nil, err
		}
		entries, ok := object[entryName].([]any)
		if !ok || len(entries) != len(rows) {
			return nil, fmt.Errorf("expected grouped result entries")
		}
		for i, row := range rows {
			value := row.Value
			if len(value) == 0 {
				value = []byte("null")
			}
			var child any
			if err = decodeNumericJSON(p.Child, value, &child); err != nil {
				return nil, err
			}
			entry, ok := entries[i].(map[string]any)
			if !ok {
				return nil, fmt.Errorf("expected grouped result entry")
			}
			name, err := groupField(entry, "value")
			if err != nil {
				return nil, err
			}
			entry[name] = child
		}
	}
	return result, nil
}

// Match encoding/json's case-insensitive struct fields without ambiguous keys.
func groupField(object map[string]any, field string) (string, error) {
	name := ""
	for key := range object {
		if strings.EqualFold(key, field) {
			if name != "" {
				return "", fmt.Errorf("ambiguous grouped result %s", field)
			}
			name = key
		}
	}
	if name == "" {
		name = field
	}
	return name, nil
}

func (g *AggregationResult[K, V]) decodeNumericGroup(raw []byte, child *ctl.Aggregate) error {
	rows, err := aggregateRows(raw)
	if err != nil {
		return err
	}
	entries := make([]Entry[K, V], len(rows))
	for i, row := range rows {
		entries[i].Type = row.Type
		if err = field("key", row.Key, &entries[i].Key); err != nil {
			return err
		}
		if len(row.Value) == 0 || bytes.Equal(bytes.TrimSpace(row.Value), []byte("null")) {
			err = field("value", row.Value, &entries[i].Value)
		} else {
			err = decodeNumericJSON(child, row.Value, &entries[i].Value)
		}
		if err != nil {
			return err
		}
	}
	g.Entries = entries
	return nil
}

func (g *TupleGroups[T]) decodeNumericGroup(raw []byte, child *ctl.Aggregate) error {
	rows, err := aggregateRows(raw)
	if err != nil {
		return err
	}
	entries := make([]TupleGroup[T], len(rows))
	for i, row := range rows {
		if err = jsonresult.DecodeNumbers(row.Key, &entries[i].Key); err != nil {
			return err
		}
		if len(entries[i].Key) < 2 {
			return fmt.Errorf("expected a compound group key")
		}
		if len(row.Value) == 0 || bytes.Equal(bytes.TrimSpace(row.Value), []byte("null")) {
			err = field("value", row.Value, &entries[i].Value)
		} else {
			err = decodeNumericJSON(child, row.Value, &entries[i].Value)
		}
		if err != nil {
			return err
		}
	}
	g.Entries = entries
	return nil
}

// DecodeJSONNull handles the v1 aggregate protocol's empty BytesValue after
// matching completion. It is not a permissive missing-frame decoder for v0.
func (p *PreparedResult[R]) DecodeJSONNull() (*R, error) {
	if p.plan == nil || p.plan.Kind == "long" || p.plan.Kind == "double" {
		return nil, nil
	}
	return p.DecodeJSON(nil)
}
