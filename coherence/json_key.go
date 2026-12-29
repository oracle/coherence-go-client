/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strconv"
	"unicode/utf8"
)

// Key identity must survive a query, event or repair. Keep the ordinary
// encoding/json behavior for values, aggregate results and control objects.
type jsonKeySerializer[K comparable] struct{ JSONSerializer[K] }

var errJSONKey = errors.New("JSON key cannot be represented without loss")

func (s jsonKeySerializer[K]) Serialize(key K) ([]byte, error) {
	data, err := s.JSONSerializer.Serialize(key)
	if err != nil {
		return nil, err
	}
	v := reflect.ValueOf(key)
	switch v.Kind() {
	case reflect.String:
		// encoding/json otherwise replaces invalid bytes with U+FFFD.
		if !utf8.ValidString(v.String()) {
			return nil, errJSONKey
		}
		if _, ok := any(key).(json.Number); ok {
			if _, err := s.Deserialize(data); err != nil {
				return nil, err
			}
		}
	case reflect.Float32, reflect.Float64:
		if !exactJSONFloat(v.Float(), data[1:]) {
			return nil, errJSONKey
		}
	}
	return data, nil
}

// A shortest round-tripping decimal need not be the exact integer. For
// example, a float whose value is 1000000000000000128 marshals as
// 1000000000000000100. Go maps also equate the two signs of zero.
func exactJSONFloat(f float64, token []byte) bool {
	if f == 0 && math.Signbit(f) {
		return false
	}
	if bytes.ContainsAny(token, ".eE") {
		return true
	}
	return strconv.FormatFloat(f, 'f', 0, 64) == string(token)
}

func (s jsonKeySerializer[K]) Deserialize(data []byte) (*K, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] != jsonSerializationPrefix {
		return nil, errJSONKey
	}
	token := bytes.TrimSpace(data[1:])
	// A dynamic key must be a scalar. In particular, do not unwrap
	// Java math objects into a string that could identify another row.
	if len(token) == 0 || token[0] == '{' || token[0] == '[' || !utf8.Valid(token) {
		return nil, errJSONKey
	}
	var key *K
	if err := json.Unmarshal(token, &key); err != nil || key == nil {
		return nil, err
	}
	v := reflect.ValueOf(*key)
	switch v.Kind() {
	case reflect.Float32, reflect.Float64:
		if encoded, err := json.Marshal(*key); err == nil && bytes.Equal(token, encoded) && exactJSONFloat(v.Float(), token) {
			return key, nil
		}
		// Only a dynamic key can switch to an exact integer. Parse the
		// original (already validated) token, never the rounded float.
		if reflect.TypeFor[K]().Kind() == reflect.Interface && string(token) != "-0" {
			var n any
			if i, err := strconv.ParseInt(string(token), 10, 64); err == nil {
				n = i
			} else if u, err := strconv.ParseUint(string(token), 10, 64); err == nil {
				n = u
			}
			if k, ok := n.(K); ok {
				return &k, nil
			}
		}
		return nil, errJSONKey
	}
	return key, nil
}
