/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// AddConditionalIndex indexes extracted values only for entries matching
// predicate. Enable forward to retain a key-to-extracted-value mapping.
// Remove it with RemoveConditionalIndex and the same index definition.
func AddConditionalIndex[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, extractor extractors.ValueExtractor[any, E], sorted, forward bool) error {
	if err := validateConditionalIndex(source, predicate, extractor); err != nil {
		return err
	}
	return executeAddIndex(ctx, source.getBaseClient(), newConditionalIndex(predicate, extractor, forward), sorted, nil)
}

// RemoveConditionalIndex removes the server registration created by
// AddConditionalIndex. Reuse the original predicate, extractor and forward option.
func RemoveConditionalIndex[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, extractor extractors.ValueExtractor[any, E], forward bool) error {
	if err := validateConditionalIndex(source, predicate, extractor); err != nil {
		return err
	}
	return executeRemoveIndex(ctx, source.getBaseClient(), newConditionalIndex(predicate, extractor, forward))
}

func validateConditionalIndex[K comparable, V, E any](source NamedMap[K, V], predicate filters.Filter, extractor extractors.ValueExtractor[any, E]) error {
	if source == nil || !filters.IsViewPredicate(predicate) || !extractors.IsValueExtractor(extractor) {
		return errors.New("a conditional index requires a source, value predicate and property extractor")
	}
	return nil
}

type conditionalIndex[E any] struct {
	Class     string                            `json:"@class"`
	Extractor extractors.ValueExtractor[any, E] `json:"extractor"`
	Filter    filters.Filter                    `json:"filter"`
	Forward   bool                              `json:"forwardIndex"`
	Optimize  bool                              `json:"optimizeMV"`
}

func newConditionalIndex[E any](predicate filters.Filter, extractor extractors.ValueExtractor[any, E], forward bool) *conditionalIndex[E] {
	return &conditionalIndex[E]{"util.extractor.ConditionalExtractor", extractor, predicate, forward, true}
}

func (c *conditionalIndex[E]) Extract(value any) (E, error) { return c.Extractor.Extract(value) }
func (c *conditionalIndex[E]) POFControl() ctl.Object {
	return ctl.New(190, ctl.Nested(c.Filter), ctl.Nested(c.Extractor), c.Forward, ctl.PrimitiveBool(c.Optimize))
}
