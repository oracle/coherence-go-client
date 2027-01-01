/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonvalue

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"
)

type member struct {
	name                 string
	keyStart, keyEnd     int
	valueStart, valueEnd int
	items, depth         int
	encodingUnsafe       bool
}

type object struct {
	fields []member
	count  int
}

type parser struct {
	raw           []byte
	dec           *json.Decoder
	limit         Limits
	count         int
	depth         int
	unsafeStrings int
}

func parse(raw []byte, l Limits) (object, error) {
	if len(raw) > l.MaxBytes {
		return object{}, ErrLimit
	}
	if !utf8.Valid(raw) {
		return object{}, fmt.Errorf("%w: invalid UTF-8", ErrInvalid)
	}
	p := parser{raw: raw, dec: json.NewDecoder(bytes.NewReader(raw)), limit: l}
	p.dec.UseNumber()
	token, err := p.dec.Token()
	if err != nil || token != json.Delim('{') {
		return object{}, fmt.Errorf("%w: expected object", ErrInvalid)
	}
	fields, err := p.readObject(1, true)
	if err != nil {
		return object{}, err
	}
	if _, err = p.dec.Token(); err != io.EOF {
		return object{}, fmt.Errorf("%w: trailing data", ErrInvalid)
	}
	return object{fields, p.count}, nil
}

func (p *parser) item() error {
	if p.count == p.limit.MaxItems {
		return ErrLimit
	}
	p.count++
	return nil
}

func (p *parser) readObject(depth int, root bool) ([]member, error) {
	if depth > p.limit.MaxDepth {
		return nil, ErrLimit
	}
	p.depth = max(p.depth, depth)
	names := make(map[string]bool)
	var fields []member
	for first := true; p.dec.More(); first = false {
		beforeCount := p.count
		if err := p.item(); err != nil {
			return nil, err
		}
		start := skipSpace(p.raw, int(p.dec.InputOffset()))
		if !first && start < len(p.raw) && p.raw[start] == ',' {
			start = skipSpace(p.raw, start+1)
		}
		token, err := p.dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || names[name] {
			return nil, fmt.Errorf("%w: invalid or duplicate member", ErrInvalid)
		}
		names[name] = true
		keyEnd := int(p.dec.InputOffset())
		if !validNameSurrogates(p.raw[start:keyEnd]) {
			return nil, fmt.Errorf("%w: unpaired surrogate in member name", ErrInvalid)
		}
		valueStart := skipSpace(p.raw, keyEnd)
		if valueStart >= len(p.raw) || p.raw[valueStart] != ':' {
			return nil, ErrInvalid
		}
		valueStart = skipSpace(p.raw, valueStart+1)
		beforeDepth := p.depth
		beforeUnsafe := p.unsafeStrings
		if root {
			p.depth = 1
		}
		if err = p.value(depth); err != nil {
			return nil, err
		}
		if root {
			fields = append(fields, member{name, start, keyEnd, valueStart, int(p.dec.InputOffset()), p.count - beforeCount, p.depth, p.unsafeStrings != beforeUnsafe})
			p.depth = max(p.depth, beforeDepth)
		}
	}
	if token, err := p.dec.Token(); err != nil || token != json.Delim('}') {
		return nil, ErrInvalid
	}
	return fields, nil
}

func (p *parser) value(depth int) error {
	start := int(p.dec.InputOffset())
	token, err := p.dec.Token()
	if err != nil {
		return ErrInvalid
	}
	if value, ok := token.(string); ok && (value == "<" || value == ">" || value == "&" || value == "\u2028" || value == "\u2029") {
		if !bytes.Contains(p.raw[start:int(p.dec.InputOffset())], []byte(`\u`)) {
			p.unsafeStrings++
		}
	}
	switch token {
	case json.Delim('{'):
		_, err = p.readObject(depth+1, false)
		return err
	case json.Delim('['):
		if depth+1 > p.limit.MaxDepth {
			return ErrLimit
		}
		p.depth = max(p.depth, depth+1)
		for p.dec.More() {
			if err = p.item(); err != nil {
				return err
			}
			if err = p.value(depth + 1); err != nil {
				return err
			}
		}
		if token, err = p.dec.Token(); err != nil || token != json.Delim(']') {
			return ErrInvalid
		}
	case json.Delim(']'), json.Delim('}'):
		return ErrInvalid
	}
	return nil
}

// encoding/json replaces unpaired UTF-16 surrogates. That is not an injective
// member-name decode, so reject them before testing ownership or duplicates.
func validNameSurrogates(raw []byte) bool {
	for i := 1; i < len(raw)-1; i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		unit, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if unit >= 0xdc00 && unit <= 0xdfff {
			return false
		}
		if unit >= 0xd800 && unit <= 0xdbff {
			if i+7 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

func skipSpace(raw []byte, offset int) int {
	for offset < len(raw) {
		switch raw[offset] {
		case ' ', '\n', '\r', '\t':
			offset++
		default:
			return offset
		}
	}
	return offset
}

type piece struct{ key, value string }

func join(maxBytes int, fields []piece) ([]byte, error) {
	size := 2
	for i, field := range fields {
		part := len(field.key) + 1 + len(field.value)
		if i > 0 {
			part++
		}
		if size > maxBytes-part {
			return nil, ErrLimit
		}
		size += part
	}
	if size > maxBytes {
		return nil, ErrLimit
	}
	out := make([]byte, 0, size)
	out = append(out, '{')
	for i, field := range fields {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, field.key...)
		out = append(out, ':')
		out = append(out, field.value...)
	}
	return append(out, '}'), nil
}
