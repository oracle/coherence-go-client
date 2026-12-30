/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package jsonkey checks JSON cache keys, including keys embedded in
// filters and processors. Ordinary JSON values do not use these rules.
package jsonkey

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"unicode/utf8"
)

var ErrInvalid = errors.New("JSON key cannot be represented without loss")

// Marshal returns the exact token to send, without the serializer prefix.
// An application mapping must retain all fields participating in key
// equality. Check its actual output before it can address another entry.
func Marshal(key any) (json.RawMessage, error) {
	v := reflect.ValueOf(key)
	if !v.Comparable() {
		return nil, ErrInvalid
	}
	data, err := json.Marshal(key)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	switch k := key.(type) {
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return data, nil
	case string:
		if !utf8.ValidString(k) {
			return nil, ErrInvalid
		}
		return data, nil
	case float32, float64:
		if !ExactFloat(v.Float(), data) {
			return nil, ErrInvalid
		}
		return data, nil
	}
	dst := reflect.New(v.Type())
	if err := json.Unmarshal(data, dst.Interface()); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if !reflect.DeepEqual(key, dst.Elem().Interface()) {
		return nil, ErrInvalid
	}
	if !ExactNumbers(v) {
		return nil, ErrInvalid
	}
	canonical, err := Normalize(data)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(dst.Elem().Interface())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if !bytes.Equal(data, encoded) {
		other, err := Normalize(encoded)
		if err != nil || !bytes.Equal(canonical, other) {
			return nil, ErrInvalid
		}
	}
	return canonical, nil
}

// ExactNumbers checks compound keys too. A field that decodes back
// to the same float can still have been written as a different integer.
func ExactNumbers(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Interface:
		return ExactNumbers(v.Elem())
	case reflect.Float32, reflect.Float64:
		if v.CanInterface() {
			token, err := json.Marshal(v.Interface())
			return err == nil && ExactFloat(v.Float(), token)
		}
	case reflect.Array:
		for i := range v.Len() {
			if !ExactNumbers(v.Index(i)) {
				return false
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if !ExactNumbers(v.Field(i)) {
				return false
			}
		}
	}
	return true
}

// Set freezes each embedded key once. Use the same bytes in the control
// that were checked for duplicates, even with a custom JSON marshaler.
type Set map[string]struct{}

func (s Set) Add(key any) (json.RawMessage, error) {
	data, err := Marshal(key)
	if err != nil {
		return nil, err
	}
	if _, ok := s[string(data)]; ok {
		return nil, fmt.Errorf("%w: duplicate encoded key", ErrInvalid)
	}
	s[string(data)] = struct{}{}
	return data, nil
}

// Normalize preserves field order and numeric tokens. Input must already
// have passed json.Marshal or json.Unmarshal. A map would drop duplicate
// fields, and decoding a number as float64 could round it.
func Normalize(data []byte) ([]byte, error) {
	if len(data) == 0 || bytes.Equal(data, []byte("null")) || !utf8.Valid(data) || !pairedSurrogates(data) {
		return nil, ErrInvalid
	}
	if data[0] == '"' && !bytes.ContainsAny(data, "\\<>&\u2028\u2029") {
		return data, nil
	}
	if data[0] != '{' && data[0] != '[' && data[0] != '"' {
		if bytes.Equal(data, []byte("-0")) {
			return nil, ErrInvalid
		}
		return data, nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return appendToken(nil, dec)
}

func appendToken(buf []byte, d *json.Decoder) ([]byte, error) {
	token, err := d.Token()
	if err != nil || token == json.Number("-0") {
		return nil, ErrInvalid
	}
	delim, compound := token.(json.Delim)
	if !compound {
		b, err := json.Marshal(token)
		if err != nil {
			return nil, ErrInvalid
		}
		return append(buf, b...), nil
	}
	buf = append(buf, byte(delim))
	var names map[string]bool
	if delim == '{' {
		names = make(map[string]bool)
	}
	for first := true; d.More(); first = false {
		if !first {
			buf = append(buf, ',')
		}
		if names != nil {
			name, err := d.Token()
			field, ok := name.(string)
			if err != nil || !ok || names[field] {
				return nil, ErrInvalid
			}
			names[field] = true
			b, _ := json.Marshal(field)
			buf = append(buf, b...)
			buf = append(buf, ':')
		}
		buf, err = appendToken(buf, d)
		if err != nil {
			return nil, err
		}
	}
	end, err := d.Token()
	closeDelim, ok := end.(json.Delim)
	if err != nil || !ok {
		return nil, ErrInvalid
	}
	return append(buf, byte(closeDelim)), nil
}

// A shortest round-tripping decimal need not be the exact integer. For
// example, a float whose value is 1000000000000000128 marshals as
// 1000000000000000100. Go maps also equate the two signs of zero.
func ExactFloat(f float64, token []byte) bool {
	if f == 0 && math.Signbit(f) {
		return false
	}
	if bytes.ContainsAny(token, ".eE") {
		return true
	}
	return strconv.FormatFloat(f, 'f', 0, 64) == string(token)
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
