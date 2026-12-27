/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

func (p *extractorProcessor[E]) POFControl() ctl.Object {
	if p.Target != 0 || len(p.Params) > 0 {
		return ctl.Object{}
	}
	return ctl.New(95, ctl.Nested(p.Extractor))
}

// ExtractWith creates an ExtractorProcessor from an existing extractor,
// including extractors.Identity when the whole entry value is needed.
func ExtractWith[E any](extractor extractors.ValueExtractor[any, E]) Processor {
	p := &extractorProcessor[E]{Extractor: extractor}
	p.abstractProcessor = newAbstractProcessor(extractorProcessorType, p)
	return p
}

func (*nopProcessor) POFControl() ctl.Object     { return ctl.New(16) }
func (*preloadProcessor) POFControl() ctl.Object { return ctl.New(98) }
func (*touchProcessor) POFControl() ctl.Object   { return ctl.New(105) }

func (p *compositeProcessor) POFControl() ctl.Object {
	if len(p.Processors) == 0 {
		return ctl.Object{}
	}
	return ctl.New(90, ctl.Children(p.Processors))
}

func conditional(id int32, f filters.Filter, fields ...any) ctl.Object {
	switch f.(type) {
	case nil, *filters.MapEventFilter, filters.MapEventFilter:
		return ctl.Object{}
	}
	return ctl.New(id, append([]any{ctl.Nested(f)}, fields...)...)
}

func (p *conditionalProcessor) POFControl() ctl.Object {
	return conditional(91, p.Filter, ctl.Nested(p.Processor))
}

func (p *conditionalPutProcessor[V]) POFControl() ctl.Object {
	return conditional(92, p.Filter, ctl.Operand{Value: p.Value}, ctl.PrimitiveBool(p.RetCurrent))
}

func (e putAllEntries[K, V]) operands(versionable bool) ctl.Entries {
	entries := ctl.Entries{Pairs: make([]ctl.Entry, len(e.Entries)), Versionable: versionable}
	for i, pair := range e.Entries {
		entries.Pairs[i] = ctl.Entry{Key: pair.Key, Value: pair.Value}
	}
	return entries
}

func (p *conditionalPutAllProcessor[K, V]) POFControl() ctl.Object {
	return conditional(93, p.Filter, p.Entries.operands(false))
}

func (p *conditionalRemoveProcessor) POFControl() ctl.Object {
	// ConditionalRemove writes a boxed Boolean even when false.
	return conditional(94, p.Filter, p.RetCurrent)
}

func (p *versionedPutProcessor[V]) POFControl() ctl.Object {
	return ctl.New(101, ctl.Operand{Value: p.Value, Versionable: true}, ctl.PrimitiveBool(p.CanInsert), ctl.PrimitiveBool(p.RetCurrent))
}
func (p *versionedPutAllProcessor[K, V]) POFControl() ctl.Object {
	return ctl.New(102, p.Entries.operands(true), ctl.PrimitiveBool(p.CanInsert), ctl.PrimitiveBool(p.RetCurrent))
}

func validProperty(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.ContainsAny(s, "().,")
}

func (u *universalUpdater) POFControl() ctl.Object {
	if !validProperty(u.Name) {
		return ctl.Object{}
	}
	return ctl.New(193, u.Name)
}

func (m propertyManipulator) POFControl() ctl.Object {
	if !validProperty(m.Name) {
		return ctl.Object{}
	}
	return ctl.New(99, m.Name, ctl.PrimitiveBool(m.UseIsPrefix))
}

func (u *compositeUpdater) POFControl() ctl.Object {
	return ctl.New(51, ctl.Nested(*u.Extractor), ctl.Nested(u.Updater))
}

func (p *updaterProcessor[V]) POFControl() ctl.Object {
	name := p.Updater.Updater.Name
	var updater any = p.Updater.Updater
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		for _, part := range strings.Split(name, ".") {
			if !validProperty(part) {
				return ctl.Object{}
			}
		}
		// Java navigates to the containing object before updating the leaf.
		path := extractors.Chained[any, any](name[:i])
		updater = &compositeUpdater{Extractor: &path, Updater: newUniversalUpdater(name[i+1:])}
	}
	return ctl.New(100, ctl.Nested(updater), ctl.Operand{Value: p.Value})
}

func (m *compositeIncrementor[I]) POFControl() ctl.Object {
	return ctl.New(51, ctl.Nested(*m.Extractor), ctl.Nested(m.Updater))
}

func number[I Number](id int32, manipulator ctl.Encoder, n I, post bool) ctl.Object {
	switch any(n).(type) {
	case int, int16, int32, int64, float32, float64:
	default:
		return ctl.Object{}
	}
	var field any = ctl.Nested(manipulator)
	if m, ok := manipulator.(*compositeIncrementor[I]); ok && m.Updater.Name == "" {
		field = nil
	}
	return ctl.New(id, field, n, ctl.PrimitiveBool(post))
}

func (p *numberIncrementor[I]) POFControl() ctl.Object {
	return number(96, p.Manipulator, p.IncBy, p.ReturnPostInc)
}
func (p *numberMultiplier[I]) POFControl() ctl.Object {
	return number(97, p.Manipulator, p.MultiplyBy, p.ReturnPostValue)
}
