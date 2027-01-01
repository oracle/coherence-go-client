/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package jsonvalue helps explicitly opted-in application values retain unread
// JSON object members. It does not change session serializers or key identity.
package jsonvalue

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	// ErrInvalid indicates invalid JSON, duplicate members or ambiguous names.
	ErrInvalid = errors.New("invalid JSON evolution object")
	// ErrLimit indicates that an input, schema or merged object exceeds a limit.
	ErrLimit = errors.New("JSON evolution limit exceeded")
	// ErrSchema indicates changed ownership or an undeclared encoded member.
	ErrSchema = errors.New("JSON evolution schema mismatch")
	// ErrEncoding indicates unread data that an enclosing JSON encoder cannot retain.
	ErrEncoding = errors.New("JSON evolution enclosing encoder incompatibility")
)

// Limits bounds each input, retained schema and merged output. MaxDepth counts
// nested containers, including the root object. MaxItems counts all object
// members and array elements together, at every depth. Zero fields select the
// corresponding default; negative fields are invalid.
type Limits struct {
	MaxBytes int
	MaxDepth int
	MaxItems int
}

// DefaultLimits returns independent defaults: 1 MiB, 64 container levels and
// 65,536 total object members plus array elements.
func DefaultLimits() Limits { return Limits{1 << 20, 64, 65536} }

func (l Limits) checked() (Limits, error) {
	if l.MaxBytes < 0 || l.MaxDepth < 0 || l.MaxItems < 0 {
		return l, fmt.Errorf("%w: negative limit", ErrInvalid)
	}
	d := DefaultLimits()
	if l.MaxBytes == 0 {
		l.MaxBytes = d.MaxBytes
	}
	if l.MaxDepth == 0 {
		l.MaxDepth = d.MaxDepth
	}
	if l.MaxItems == 0 {
		l.MaxItems = d.MaxItems
	}
	return l, nil
}

// State holds detached, immutable unread members and their owning schema.
// Copy it with the application value. The zero value represents a new object.
// State has no exported storage and cannot be edited through a copied value.
type State struct {
	schema  string
	members []savedMember // immutable after CaptureObject returns; never exposed
}

type savedMember struct {
	name, key, value string
	items, depth     int
	encodingUnsafe   bool
}

// CaptureObject validates raw JSON and retains members outside ownedNames.
// ownedNames must list the complete schema, including members currently absent
// or omitted by an encoder. Names are exact and case-unambiguous. Input bytes
// and the ownedNames slice are not retained. No application hook runs. Install
// the returned state only after the application's own decoding succeeds.
func CaptureObject(raw []byte, ownedNames []string, limits Limits) (State, error) {
	l, err := limits.checked()
	if err != nil {
		return State{}, err
	}
	s, err := newSchema(ownedNames, l)
	if err != nil {
		return State{}, err
	}
	o, err := parse(raw, l)
	if err != nil {
		return State{}, err
	}
	for _, field := range o.fields {
		if _, err := s.owns(field.name); err != nil {
			return State{}, err
		}
	}
	// Preserve the original member positions without keeping old owned values.
	// Only now, after complete validation, allocate detached retained strings.
	members := make([]savedMember, len(o.fields))
	for i, field := range o.fields {
		m := savedMember{name: field.name, key: string(raw[field.keyStart:field.keyEnd])}
		if !s.names[field.name] {
			m.value = string(raw[field.valueStart:field.valueEnd])
			m.items, m.depth = field.items, field.depth
			m.encodingUnsafe = field.encodingUnsafe
		}
		members[i] = m
	}
	return State{s.id, members}, nil
}

// MergeObject combines the application's final encoded owned members with
// unread members. No application encoder runs. An omitted owned member stays
// omitted; a supplied null remains explicit null. Output must contain only
// declared owned members. Nonzero state must belong to the same complete schema
// (declaration order does not matter). Original member positions and raw unknown
// tokens are preserved; newly introduced owned members follow in encoder order.
// The returned bytes are newly owned.
func MergeObject(encodedKnown []byte, ownedNames []string, state State, limits Limits) ([]byte, error) {
	return mergeObject(encodedKnown, ownedNames, state, limits, false)
}

func mergeObject(encodedKnown []byte, ownedNames []string, state State, limits Limits, forMarshal bool) ([]byte, error) {
	l, err := limits.checked()
	if err != nil {
		return nil, err
	}
	s, err := newSchema(ownedNames, l)
	if err != nil {
		return nil, err
	}
	if state.schema != "" && state.schema != s.id {
		return nil, ErrSchema
	}
	known, err := parse(encodedKnown, l)
	if err != nil {
		return nil, err
	}
	for _, field := range known.fields {
		owned, err := s.owns(field.name)
		if err != nil {
			return nil, err
		}
		if !owned {
			return nil, fmt.Errorf("%w: undeclared encoded member %q", ErrSchema, field.name)
		}
	}
	byName := make(map[string]member, len(known.fields))
	for _, field := range known.fields {
		byName[field.name] = field
	}
	var output []piece
	items := known.count
	for _, saved := range state.members {
		if saved.value == "" { // original owned position, even when now omitted
			if field, exists := byName[saved.name]; exists {
				output = append(output, piece{saved.key, string(encodedKnown[field.valueStart:field.valueEnd])})
				delete(byName, saved.name)
			}
			continue
		}
		if saved.depth > l.MaxDepth || saved.items > l.MaxItems-items {
			return nil, ErrLimit
		}
		if forMarshal && saved.encodingUnsafe {
			return nil, fmt.Errorf("%w: unread member %q", ErrEncoding, saved.name)
		}
		items += saved.items
		output = append(output, piece{saved.key, saved.value})
	}
	for _, field := range known.fields {
		if _, exists := byName[field.name]; exists {
			output = append(output, piece{string(encodedKnown[field.keyStart:field.keyEnd]), string(encodedKnown[field.valueStart:field.valueEnd])})
		}
	}
	return join(l.MaxBytes, output)
}

// MergeForMarshal combines owned and unread members for use in a MarshalJSON
// hook. Unlike raw MergeObject, it rejects retained one-character string values
// that encoding/json would rewrite with a Unicode escape: literal <, >, &,
// U+2028 and U+2029. Java JSON can distinguish these from already escaped
// Character values. Member names, multi-character strings and application-owned
// values are unaffected. Incompatible retained strings return an error wrapping
// ErrEncoding. Other outer-encoder whitespace
// and escape normalization still applies; this is not an exact-byte serializer.
func MergeForMarshal(encodedKnown []byte, ownedNames []string, state State, limits Limits) ([]byte, error) {
	return mergeObject(encodedKnown, ownedNames, state, limits, true)
}

type schema struct {
	id     string
	names  map[string]bool
	folded map[string]string
}

func newSchema(names []string, l Limits) (schema, error) {
	if len(names) > l.MaxItems {
		return schema{}, ErrLimit
	}
	size := 2 // nonempty prefix distinguishes captured empty ownership from zero State
	for _, name := range names {
		if !utf8.ValidString(name) {
			return schema{}, fmt.Errorf("%w: invalid UTF-8 owned name", ErrInvalid)
		}
		part := len(strconv.Itoa(len(name))) + 1
		if size > l.MaxBytes-part || len(name) > l.MaxBytes-size-part {
			return schema{}, ErrLimit
		}
		size += part + len(name)
	}
	if size > l.MaxBytes {
		return schema{}, ErrLimit
	}
	s := schema{names: make(map[string]bool, len(names)), folded: make(map[string]string, len(names))}
	for _, name := range names {
		key := fold(name)
		if _, exists := s.folded[key]; exists {
			return schema{}, fmt.Errorf("%w: duplicate or case-conflicting owned names", ErrInvalid)
		}
		s.names[name], s.folded[key] = true, name
	}
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	var id strings.Builder
	id.Grow(size)
	id.WriteString("s:")
	for _, name := range sorted {
		id.WriteString(strconv.Itoa(len(name)))
		id.WriteByte(':')
		id.WriteString(name)
	}
	s.id = id.String()
	return s, nil
}

func (s schema) owns(name string) (bool, error) {
	if s.names[name] {
		return true, nil
	}
	if _, exists := s.folded[fold(name)]; exists {
		return false, fmt.Errorf("%w: case-conflicting member %q", ErrInvalid, name)
	}
	return false, nil
}

// Fold Unicode simple-fold cycles, matching the case equivalence used by
// encoding/json without comparing each name against every owned name.
func fold(name string) string {
	return strings.Map(func(r rune) rune {
		least := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			if next < least {
				least = next
			}
		}
		return least
	}, name)
}
