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
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"unicode/utf8"
)

// Key identity must survive a query, event or repair. Keep the ordinary
// encoding/json behavior for values, aggregate results and control objects.
type jsonKeySerializer[K comparable] struct{ JSONSerializer[K] }

// ErrInvalidJSONKey indicates a JSON key that cannot be represented
// faithfully by the map's key type. Check wrapped errors with errors.Is.
var ErrInvalidJSONKey = errors.New("JSON key cannot be represented without loss")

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
			return nil, ErrInvalidJSONKey
		}
		if _, ok := any(key).(json.Number); ok {
			if _, err := s.Deserialize(data); err != nil {
				return nil, err
			}
		}
	case reflect.Float32, reflect.Float64:
		if !exactJSONFloat(v.Float(), data[1:]) {
			return nil, ErrInvalidJSONKey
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
		return nil, ErrInvalidJSONKey
	}
	token := bytes.TrimSpace(data[1:])
	// Key decoding must never use the ordinary JSON value conversions.
	// In particular a math.BigInt with value "1" is not the string key "1".
	if len(token) == 0 || !utf8.Valid(token) {
		return nil, ErrInvalidJSONKey
	}
	dynamic := reflect.TypeFor[K]().Kind() == reflect.Interface
	if dynamic && (token[0] == '{' || token[0] == '[') {
		return nil, ErrInvalidJSONKey
	}
	var key *K
	if err := json.Unmarshal(token, &key); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidJSONKey, err)
	}
	if key == nil || !reflect.ValueOf(*key).Comparable() || !pairedSurrogates(token) {
		return nil, ErrInvalidJSONKey
	}
	// Built-in scalar types have no custom JSON methods. Unmarshal
	// already enforces integer width and scalar type.
	switch any(*key).(type) {
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		if string(token) == "-0" {
			return nil, ErrInvalidJSONKey
		}
		return key, nil
	}
	encoded, err := json.Marshal(*key)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidJSONKey, err)
	}
	v := reflect.ValueOf(*key)
	switch v.Kind() {
	case reflect.Float32, reflect.Float64:
		if bytes.Equal(token, encoded) && exactJSONFloat(v.Float(), token) {
			return key, nil
		}
		// Only a dynamic key can switch to an exact integer. Parse the
		// original (already validated) token, never the rounded float.
		if dynamic && string(token) != "-0" {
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
		return nil, ErrInvalidJSONKey
	}
	if !sameJSONKey(token, encoded) {
		return nil, ErrInvalidJSONKey
	}
	return key, nil
}

// Compare against the incoming key, not a second decode of the narrowed
// Go value. Field order can affect lookup on the server. Allow differences
// in whitespace and string escapes without rounding numbers or hiding
// duplicate fields in an intermediate map.
func sameJSONKey(raw, encoded []byte) bool {
	if bytes.Equal(raw, encoded) && !bytes.Contains(raw, []byte("-0")) {
		return true
	}
	a := json.NewDecoder(bytes.NewReader(raw))
	b := json.NewDecoder(bytes.NewReader(encoded))
	a.UseNumber()
	b.UseNumber()
	for {
		x, err := a.Token()
		y, other := b.Token()
		if err != nil || other != nil {
			return err == io.EOF && other == io.EOF
		}
		if x != y || x == json.Number("-0") {
			return false
		}
	}
}

// encoding/json silently replaces isolated UTF-16 surrogates with U+FFFD.
// The caller has already checked JSON syntax, including all escape lengths.
func pairedSurrogates(raw []byte) bool {
	for {
		i := bytes.IndexByte(raw, '\\')
		if i < 0 {
			return true
		}
		if i+1 >= len(raw) {
			return false
		}
		if raw[i+1] != 'u' {
			raw = raw[i+2:]
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		unit, _ := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		raw = raw[i+6:]
		if unit < 0xd800 || unit > 0xdfff {
			continue
		}
		if unit > 0xdbff || len(raw) < 6 || raw[0] != '\\' || raw[1] != 'u' {
			return false
		}
		low, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		raw = raw[6:]
	}
}
