/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extractors

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// PofExtractor selects a binary property of the original cache entry.
type PofExtractor[E any] struct {
	path   pofcontrol.Path
	target int32
}

// Pof builds a PofExtractor for POF sessions backed by POF storage. Supply
// 1 to 64 non-negative indexes below math.MaxInt32. Use any to let Java
// infer the result, or int16, int32, int64, float32, float64, bool, pof.Octet,
// pof.Binary or string to specify the Java type of compact or missing fields.
// Unsupported types and invalid paths fail during request serialization.
func Pof[E any](indexes ...int32) *PofExtractor[E] {
	return &PofExtractor[E]{path: pofcontrol.NewPath(indexes)}
}

// FromKey returns a new extractor targeting the binary key.
func (e PofExtractor[E]) FromKey() *PofExtractor[E] {
	e.target = 1
	return &e
}

// Extract is implemented by the server.
func (*PofExtractor[E]) Extract(any) (E, error) {
	var zero E
	return zero, nil
}

func (*PofExtractor[E]) entryRequirement() (bool, bool) { return true, true }

// MarshalJSON rejects binary navigation on JSON sessions.
func (*PofExtractor[E]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: PofExtractor requires a POF session", pof.ErrUnsupported)
}

// POFControl binds the target, navigator and optional Java result hint.
func (e *PofExtractor[E]) POFControl() ctl.Object {
	if reflect.TypeFor[E]() == reflect.TypeFor[any]() {
		return ctl.New(58, e.target, ctl.Nested(e.path))
	}
	id, ok := pathTypeID[reflect.TypeFor[E]()]
	if !ok {
		return ctl.Object{}
	}
	// Java writes the signed POF type ID relative to T_UNKNOWN (-65)
	// as a Long. Even a VALUE target of zero is explicitly written.
	return ctl.New(58, e.target, ctl.Nested(e.path), id+65)
}

var pathTypeID = map[reflect.Type]int64{
	reflect.TypeFor[int16](): -1, reflect.TypeFor[int32](): -2, reflect.TypeFor[int64](): -3,
	reflect.TypeFor[float32](): -5, reflect.TypeFor[float64](): -6, reflect.TypeFor[bool](): -11,
	reflect.TypeFor[pof.Octet](): -12, reflect.TypeFor[pof.Binary](): -13, reflect.TypeFor[string](): -15,
}

type keyExtractor[E any] struct {
	abstractExtractor
	Extractor ValueExtractor[any, E] `json:"extractor"`
}

func (e *keyExtractor[E]) Extract(key any) (E, error) { return e.Extractor.Extract(key) }
func (e *keyExtractor[E]) POFControl() ctl.Object     { return ctl.New(53, ctl.Nested(e.Extractor)) }

// Key returns a KeyExtractor for the entire key or for one delegate applied
// to the key. For example, Key[string]() selects a string key and
// Key(Extract[string]("tenant")) selects its tenant property. Key(Pof[int64](1))
// directly targets the binary key, like Pof[int64](1).FromKey().
func Key[E any](delegate ...ValueExtractor[any, E]) ValueExtractor[any, E] {
	var child ValueExtractor[any, E]
	switch len(delegate) {
	case 0:
		child = Identity[E]()
	case 1:
		child = delegate[0]
		switch e := child.(type) {
		case *PofExtractor[E]:
			if e != nil {
				return e.FromKey()
			}
		case *keyExtractor[E]:
			if e != nil {
				return e
			}
		}
	}
	if needs, valid := entryRequirement(child); !valid || needs {
		return invalidExtractor[E]{"Key requires a single extractor that can run on the key"}
	}
	return &keyExtractor[E]{abstractExtractor{Type: keyExtractorType}, child}
}

// MultiOf projects several extractors, in order, against the same entry.
// Each child can have its own result type. Read the projection as []any.
func MultiOf(parts ...any) ValueExtractor[any, any] {
	return sequence[any](multiExtractorType, parts)
}

// Chain applies extractors in sequence. Only the first has access to the
// original cache entry, including its key and binary representation.
func Chain[E any](parts ...any) ValueExtractor[any, E] {
	return sequence[E](chainedExtractorType, parts)
}

func sequence[E any](kind string, parts []any) ValueExtractor[any, E] {
	if len(parts) == 0 {
		return invalidExtractor[E]{"empty extractor sequence"}
	}
	var entry bool
	for i, part := range parts {
		needs, ok := entryRequirement(part)
		if !ok || (needs && kind == chainedExtractorType && i != 0) {
			return invalidExtractor[E]{"invalid extractor or original entry unavailable"}
		}
		entry = entry || needs
	}
	return &compositeExtractor[any, E]{abstractExtractor: abstractExtractor{Type: kind}, Extractors: slices.Clone(parts), entry: entry}
}

// Go's ValueExtractor[any, E] has a different method signature for each
// result type. Check heterogeneous projections before either serializer runs.
func entryRequirement(part any) (bool, bool) {
	e, ok := part.(interface{ entryRequirement() (bool, bool) })
	if !ok || reflect.ValueOf(e).Kind() != reflect.Pointer || reflect.ValueOf(e).IsNil() {
		return false, false
	}
	return e.entryRequirement()
}

func (e *abstractExtractor) entryRequirement() (bool, bool) {
	return e.Type == keyExtractorType, e.Type != universalExtractorType || strings.TrimSpace(e.Name) != ""
}

func (e *compositeExtractor[T, E]) entryRequirement() (bool, bool) { return e.entry, true }

type invalidExtractor[E any] struct{ reason string }

func (e invalidExtractor[E]) Extract(any) (E, error) {
	var zero E
	return zero, fmt.Errorf("%w: %s", pof.ErrUnsupported, e.reason)
}
func (e invalidExtractor[E]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: %s", pof.ErrUnsupported, e.reason)
}

// IsViewKeyExtractor reports whether the extractor reads only the key and
// is valid for continuous queries, even when the entry has no value yet.
func IsViewKeyExtractor[T, E any](e ValueExtractor[T, E]) bool {
	switch v := any(e).(type) {
	case *keyExtractor[E]:
		return IsViewExtractor(e)
	case *PofExtractor[E]:
		return IsViewExtractor(e) && v.target == 1
	}
	return false
}

// ProposalProperty identifies a simple value property that can be read
// from the encoded proposal. It excludes methods, key delegates and chains.
func ProposalProperty[E any](e ValueExtractor[any, E], format string) (string, int32, bool) {
	switch x := e.(type) {
	case *universalExtractor[any, E]:
		if x != nil && format == "json" && x.viewStep() && !strings.ContainsAny(x.Name, ".@") {
			return x.Name, 0, true
		}
	case *PofExtractor[E]:
		if x != nil && format == "pof" && x.target == 0 {
			i, ok := x.path.Property()
			return "", i, ok
		}
	}
	return "", 0, false
}
