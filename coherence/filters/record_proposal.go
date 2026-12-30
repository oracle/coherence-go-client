/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

type proposedRecord struct {
	fields map[string]json.RawMessage
	raw    pof.RawValue
}

// SplitRecordProposal separates entry-side key checks from comparisons
// on an encoded Go struct. Only direct JSON properties (string or int32)
// and POF field indexes (also int64) are supported. A missing, null or
// incompatible field always rejects the proposal, even for inequality.
func SplitRecordProposal[V any](f Filter, format string) (Filter, func([]byte) bool, error) {
	var guards []Filter
	var tests []func(proposedRecord) bool
	var visit func(Filter) bool
	visit = func(f Filter) bool {
		if IsKeyPredicate(f) {
			guards = append(guards, f)
			return true
		}
		switch f.(type) {
		case *allFilter, *betweenFilter[int32], *betweenFilter[int64], *betweenFilter[string]:
			for _, child := range f.(interface{ predicates() []Filter }).predicates() {
				if !visit(child) {
					return false
				}
			}
		default:
			test := recordComparison[V, string](f, format)
			if test == nil {
				test = recordComparison[V, int32](f, format)
			}
			if test == nil && format == "pof" {
				test = recordComparison[V, int64](f, format)
			}
			if test == nil {
				return false
			}
			tests = append(tests, test)
		}
		return true
	}
	if reflect.TypeFor[V]().Kind() != reflect.Struct || !IsViewPredicate(f) || !visit(f) || len(tests) == 0 {
		return nil, nil, errors.New("expected direct record property comparisons with optional key guards")
	}
	guard := Always()
	if len(guards) == 1 {
		guard = guards[0]
	} else if len(guards) > 1 {
		guard = All(guards...)
	}
	return guard, func(frame []byte) bool {
		var record proposedRecord
		if format == "json" {
			if len(frame) < 2 || frame[0] != 0x15 || json.Unmarshal(frame[1:], &record.fields) != nil {
				return false
			}
			if _, err := jsonkey.Normalize(frame[1:]); err != nil {
				return false
			}
			for name := range record.fields {
				if strings.HasPrefix(name, "@") {
					return false
				}
			}
		} else {
			raw, err := pof.NewRawValue(frame)
			if err != nil {
				return false
			}
			record.raw = raw
		}
		for _, test := range tests {
			if !test(record) {
				return false
			}
		}
		return true
	}, nil
}

func recordComparison[V any, E int32 | int64 | string](f Filter, format string) func(proposedRecord) bool {
	p, test := proposalOperand[E](f)
	if p == nil {
		return nil
	}
	name, index, ok := extractors.ProposalProperty(p.Extractor, format)
	if !ok {
		return nil
	}
	if format == "json" {
		if !directField[V, E](name) {
			return nil
		}
		return func(record proposedRecord) bool {
			var value *E
			return json.Unmarshal(record.fields[name], &value) == nil && value != nil && test(*value)
		}
	}
	codec := pof.NewSerializer[E](nil)
	return func(record proposedRecord) bool {
		field, present, err := record.raw.Property(index)
		if err != nil || !present {
			return false
		}
		value, err := codec.Deserialize(field.Bytes())
		return err == nil && value != nil && test(*value)
	}
}

func directField[V, E any](name string) bool {
	t := reflect.TypeFor[V]()
	marshaler := reflect.TypeFor[json.Marshaler]()
	if t.Implements(marshaler) || reflect.PointerTo(t).Implements(marshaler) {
		return false
	}
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		label, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		if label == "" {
			label = field.Name
		}
		if label == name && label != "-" && field.IsExported() && !field.Anonymous && !strings.Contains(options, "string") {
			return field.Type == reflect.TypeFor[E]() || field.Type == reflect.TypeFor[*E]()
		}
	}
	return false
}
