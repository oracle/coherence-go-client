/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package jsonresult decodes Coherence JSON arithmetic values.
package jsonresult

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
)

// Scalar unwraps only a top-level arithmetic envelope. An enclosing
// application object, list or group owns its own fields.
func Scalar(raw []byte) ([]byte, error) {
	data := bytes.TrimSpace(raw)
	if len(data) == 0 || data[0] != '{' || !bytes.Contains(data, []byte("math.Big")) {
		return raw, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	var class string
	if json.Unmarshal(fields["@class"], &class) != nil || !numeric(class) {
		return raw, nil
	}
	value, ok := fields["value"]
	if !ok || bytes.Equal(value, []byte("null")) {
		return nil, fmt.Errorf("missing %s value", class)
	}
	return value, nil
}

func numeric(class string) bool { return class == "math.BigInt" || class == "math.BigDec" }

// Decode handles one aggregate result or a field of a grouped result.
// Dynamic results can themselves contain heterogeneous lists and maps.
func Decode(raw []byte, out any) error {
	switch target := out.(type) {
	case *any:
		var item any
		if err := json.Unmarshal(raw, &item); err != nil {
			return err
		}
		v, err := dynamic(item)
		if err == nil {
			*target = v
		}
		return err
	case *[]any:
		var items []any
		if err := json.Unmarshal(raw, &items); err != nil {
			return err
		}
		if _, err := dynamic(items); err != nil {
			return err
		}
		*target = items
		return nil
	}
	data, err := Scalar(raw)
	if err != nil {
		return err
	}
	if n, ok := out.(*big.Int); ok && len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		return integer(n, s)
	}
	return json.Unmarshal(data, out)
}

func dynamic(v any) (any, error) {
	switch x := v.(type) {
	case []any:
		for i, item := range x {
			child, err := dynamic(item)
			if err != nil {
				return nil, err
			}
			x[i] = child
		}
	case map[string]any:
		if class, _ := x["@class"].(string); numeric(class) {
			return arithmetic(class, x["value"])
		}
		for k, item := range x {
			child, err := dynamic(item)
			if err != nil {
				return nil, err
			}
			x[k] = child
		}
	}
	return v, nil
}

func integer(dst *big.Int, value string) error {
	if _, ok := dst.SetString(value, 10); !ok {
		return fmt.Errorf("invalid math.BigInt value")
	}
	return nil
}

func arithmetic(class string, value any) (any, error) {
	s, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("invalid %s value", class)
	}
	if class == "math.BigInt" {
		var n big.Int
		err := integer(&n, s)
		return n, err
	}
	var r big.Rat
	err := r.UnmarshalText([]byte(s))
	return r, err
}
