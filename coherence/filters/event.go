/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"errors"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// EventOrigin selects events using the server's synthetic flag. A
// synthetic event can have causes other than expiry.
type EventOrigin int32

const (
	Synthetic EventOrigin = 1
	Natural   EventOrigin = 2
)

// ValueChange selects updates where the extracted old and new properties
// differ. The extractor operates on materialized values. Use this as the
// complete filter when adding or removing a map listener.
func ValueChange[E any](extractor extractors.ValueExtractor[any, E]) Filter {
	f := &valueChange[E]{Extractor: extractor}
	f.singleFilterHolder = newSingleFilterHolder("util.filter.ValueChangeEventFilter", nil, f)
	return f
}

type valueChange[E any] struct {
	*singleFilterHolder
	Extractor extractors.ValueExtractor[any, E] `json:"extractor"`
}

func (f *valueChange[E]) validEvent() bool { return extractors.IsValueExtractor(f.Extractor) }
func (f *valueChange[E]) MarshalJSON() ([]byte, error) {
	if !f.validEvent() {
		return nil, errors.New("value change requires a materialized value extractor")
	}
	type wire valueChange[E]
	return json.Marshal((*wire)(f))
}
func (f *valueChange[E]) POFControl() ctl.Object {
	if !f.validEvent() {
		return ctl.Object{}
	}
	return ctl.New(85, ctl.Nested(f.Extractor))
}

// CacheEvent combines a map event mask and value predicate with a server
// event origin. Combine Synthetic and Natural with | to accept both.
func CacheEvent(mask MapEventMask, predicate Filter, origin EventOrigin) Filter {
	if predicate == nil {
		predicate = Always()
	}
	f := &cacheEvent{Mask: mask, SyntheticMask: origin}
	f.singleFilterHolder = newSingleFilterHolder("util.filter.CacheEventFilter", predicate, f)
	return f
}

type cacheEvent struct {
	*singleFilterHolder
	Mask          MapEventMask `json:"mask"`
	SyntheticMask EventOrigin  `json:"syntheticMask"`
}

func (f *cacheEvent) validEvent() bool {
	return f.Mask > 0 && f.Mask&^0x3f == 0 && f.SyntheticMask > 0 && f.SyntheticMask&^(Natural|Synthetic) == 0 && !restricted(f.Filter, true, 0)
}
func (f *cacheEvent) MarshalJSON() ([]byte, error) {
	if !f.validEvent() {
		return nil, errors.New("invalid cache event mask, origin or value predicate")
	}
	type wire cacheEvent
	return json.Marshal((*wire)(f))
}
func (f *cacheEvent) POFControl() ctl.Object {
	if !f.validEvent() {
		return ctl.Object{}
	}
	fields := make([]any, 11)
	fields[0], fields[1] = int32(f.Mask), ctl.Nested(f.Filter)
	for i := 2; i < 10; i++ {
		fields[i] = ctl.Omit{}
	}
	// Java writes the first primitive following an empty nested object
	// with its explicit type. Nonempty predicates restore compact encoding.
	switch f.Filter.(type) {
	case *alwaysFilter, *neverFilter, *presentFilter:
		fields[10] = int32(f.SyntheticMask)
	default:
		fields[10] = ctl.PrimitiveInt(f.SyntheticMask)
	}
	return ctl.New(203, fields...)
}

// SemiLite requests events with a new value but no old value. This
// transformer requires a POF session. Use a full filter listener.
func SemiLite(mask MapEventMask, predicate Filter) Filter {
	f := &semiLite{}
	f.singleFilterHolder = newSingleFilterHolder("util.filter.MapEventTransformerFilter", NewEventFilter(mask, predicate), f)
	return f
}

type semiLite struct{ *singleFilterHolder }
type semiLiteTransformer struct{}

func (semiLiteTransformer) POFControl() ctl.Object { return ctl.New(120) }
func (f *semiLite) validEvent() bool {
	event := f.Filter.(*MapEventFilter)
	return event.Mask > 0 && event.Mask&^0x3f == 0 && !restricted(event.Filter, true, 0)
}
func (*semiLite) MarshalJSON() ([]byte, error) {
	return nil, errors.New("SemiLiteEventTransformer requires a POF session")
}
func (f *semiLite) POFControl() ctl.Object {
	if !f.validEvent() {
		return ctl.Object{}
	}
	return ctl.New(88, ctl.Nested(f.Filter), ctl.Nested(semiLiteTransformer{}))
}

// A map event is a listener root. Its inner filter runs on ordinary values.
// A value receiver covers both public forms of the legacy selector.
func (f MapEventFilter) validEvent() bool {
	return f.singleFilterHolder != nil && (f.Filter == nil || !restricted(f.Filter, true, 0))
}

type eventSelector interface{ validEvent() bool }

// IsEventSelector reports whether f is a standalone server event control.
func IsEventSelector(f Filter) bool {
	_, ok := f.(eventSelector)
	return ok
}
