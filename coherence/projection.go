/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// ProjectedEvent carries the original key and the results of applying the
// extractor on the server. Old and New are nil for absent or null results.
// Expired is nil on v0 because the protocol omits that flag.
type ProjectedEvent[K comparable, E any] struct {
	Key                K
	Type               MapEventType
	Old, New           *E
	Synthetic, Priming bool
	Expired            *bool
}

// ProjectionSubscription identifies one callback. Close it to unregister
// without releasing the source or its other listeners.
type ProjectionSubscription struct {
	remove func(context.Context) error
}

// Close removes this callback and waits for any necessary server acknowledgement.
// Already queued callbacks can still run. A failed removal may be retried.
func (p *ProjectionSubscription) Close(ctx context.Context) error {
	return p.remove(ctx)
}

// ListenProjected registers a full event listener. The proxy filters source
// values first, then extracts the same property from the old and new values.
// A nil predicate matches all entries. The extractor operates on materialized
// values, so key and binary-path extractors are unsupported. The callback gets
// an error if a projected event cannot be decoded. The context covers
// registration. Use the returned subscription to stop listening.
func ListenProjected[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, property extractors.ValueExtractor[any, E], callback func(ProjectedEvent[K, E], error)) (*ProjectionSubscription, error) {
	if source == nil {
		return nil, errors.New("a projection requires a source")
	}
	if callback == nil || !extractors.IsValueExtractor(property) {
		return nil, errors.New("expected a value extractor and a projection callback")
	}
	if predicate == nil {
		predicate = filters.Always()
	}
	if !filters.IsViewPredicate(predicate) {
		return nil, errors.New("expected a supported value predicate for event projection")
	}
	filter := newProjectionFilter(predicate, property)
	codec := sessionSerializer[E](source.getBaseClient().session)
	listener := NewMapListener[K, V]().OnAny(func(event MapEvent[K, V]) {
		callback(decodeProjection(event.(*mapEvent[K, V]), codec))
	})
	if err := source.AddFilterListener(ctx, listener, filter); err != nil {
		return nil, err
	}
	return &ProjectionSubscription{remove: func(ctx context.Context) error {
		return source.RemoveFilterListener(ctx, listener, filter)
	}}, nil
}

func decodeProjection[K comparable, V, E any](e *mapEvent[K, V], codec Serializer[E]) (ProjectedEvent[K, E], error) {
	out := ProjectedEvent[K, E]{Type: e.eventType, Priming: e.isPriming, Synthetic: e.isSynthetic}
	if e.hasExpiry {
		out.Expired = &e.isExpired
	}
	if !e.transformed {
		return out, errors.New("expected a transformed event")
	}
	key, err := e.Key()
	if err != nil {
		return out, err
	}
	if key == nil {
		return out, errors.New("missing projected event key")
	}
	out.Key = *key
	decode := func(frame *[]byte) (*E, error) {
		if frame == nil || len(*frame) == 0 {
			return nil, nil
		}
		return codec.Deserialize(*frame)
	}
	if out.Old, err = decode(e.oldValueBytes); err != nil {
		return out, fmt.Errorf("old projected value: %w", err)
	}
	if out.New, err = decode(e.newValueBytes); err != nil {
		return out, fmt.Errorf("new projected value: %w", err)
	}
	return out, nil
}

// Only this package constructs the outer event filter. Reuse the listener
// registry's frozen wire subscription for sharing, recovery and removal.
type projectionFilter struct {
	filters.Filter `json:"-"`
	Class          string                  `json:"@class"`
	Event          *filters.MapEventFilter `json:"filter"`
	Transformer    eventTransformer        `json:"transformer"`
}
type eventTransformer struct {
	Class string `json:"@class"`
	Old   any    `json:"extractorOld"`
	New   any    `json:"extractorNew"`
}

func newProjectionFilter(predicate filters.Filter, property any) *projectionFilter {
	return &projectionFilter{
		Class: "util.filter.MapEventTransformerFilter", Event: filters.NewEventFilterFromFilter(predicate),
		Transformer: eventTransformer{"util.transformer.ExtractorEventTransformer", property, property},
	}
}
func (f *projectionFilter) POFControl() ctl.Object {
	return ctl.New(88, ctl.Nested(f.Event), ctl.Nested(f.Transformer))
}
func (t eventTransformer) POFControl() ctl.Object {
	// In this nested Java control the same-extractor flag is an explicit Boolean.
	return ctl.New(121, true, ctl.Nested(t.New))
}
