/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// These are control positions, never application operands. Unknown application
// classes are opaque even if they have fields named filter, value or processor.
var requiredChildren = map[string][]string{
	"processor.ConditionalPut":         {"filter"},
	"processor.ConditionalPutAll":      {"filter"},
	"processor.ConditionalRemove":      {"filter"},
	"processor.ConditionalProcessor":   {"filter", "processor"},
	"processor.PriorityProcessor":      {"processor"},
	"processor.ExtractorProcessor":     {"extractor"},
	"filter.NotFilter":                 {"filter"},
	"filter.InKeySetFilter":            {"filter"},
	"filter.KeyAssociatedFilter":       {"filter"},
	"filter.PartitionedFilter":         {"filter"},
	"filter.PriorityFilter":            {"filter"},
	"filter.LimitFilter":               {"filter"},
	"filter.MapEventTransformerFilter": {"filter", "transformer"},
	"filter.ValueChangeEventFilter":    {"extractor"},
	"filter.EqualsFilter":              {"extractor"},
	"filter.NotEqualsFilter":           {"extractor"},
	"filter.GreaterFilter":             {"extractor"},
	"filter.GreaterEqualsFilter":       {"extractor"},
	"filter.LessFilter":                {"extractor"},
	"filter.LessEqualsFilter":          {"extractor"},
	"filter.IsNullFilter":              {"extractor"},
	"filter.IsNotNullFilter":           {"extractor"},
	"filter.InFilter":                  {"extractor"},
	"filter.ContainsFilter":            {"extractor"},
	"filter.ContainsAllFilter":         {"extractor"},
	"filter.ContainsAnyFilter":         {"extractor"},
	"filter.LikeFilter":                {"extractor"},
	"filter.RegexFilter":               {"extractor"},
	"extractor.KeyExtractor":           {"extractor"},
	"extractor.ConditionalExtractor":   {"filter", "extractor"},
	"extractor.CompositeUpdater":       {"extractor", "updater"},
	"comparator.ExtractorComparator":   {"extractor"},
	"aggregator.GroupAggregator":       {"extractor", "aggregator"},
	"aggregator.PriorityAggregator":    {"aggregator"},
	"aggregator.TopNAggregator":        {"extractor"},
	"aggregator.LongMin":               {"extractor"},
	"aggregator.LongMax":               {"extractor"},
	"aggregator.LongSum":               {"extractor"},
	"aggregator.DoubleMin":             {"extractor"},
	"aggregator.DoubleMax":             {"extractor"},
	"aggregator.DoubleSum":             {"extractor"},
	"aggregator.DoubleAverage":         {"extractor"},
	"aggregator.BigDecimalSum":         {"extractor"},
	"aggregator.BigDecimalAverage":     {"extractor"},
	"aggregator.BigDecimalMin":         {"extractor"},
	"aggregator.BigDecimalMax":         {"extractor"},
	"aggregator.ComparableMin":         {"extractor"},
	"aggregator.ComparableMax":         {"extractor"},
	"aggregator.DistinctValues":        {"extractor"},
	"aggregator.ReducerAggregator":     {"extractor"},
}

type childArray struct {
	kind  string
	min   int
	exact bool
}

var arrayChildren = map[string]childArray{
	"filter.AndFilter":                   {"filter", 2, true},
	"filter.OrFilter":                    {"filter", 2, true},
	"filter.XorFilter":                   {"filter", 2, true},
	"filter.BetweenFilter":               {"filter", 2, true},
	"filter.AllFilter":                   {"filter", 0, false},
	"filter.AnyFilter":                   {"filter", 0, false},
	"processor.CompositeProcessor":       {"processor", 1, false},
	"aggregator.CompositeAggregator":     {"aggregator", 1, false},
	"extractor.ChainedExtractor":         {"extractor", 1, false},
	"extractor.MultiExtractor":           {"extractor", 1, false},
	"extractor.ComparisonValueExtractor": {"extractor", 2, true},
	"comparator.ChainedComparator":       {"comparator", 1, false},
}

// ValidateJSON checks the exact control document after application marshalers
// have run. It never marshals a control again or decodes application values.
func ValidateJSON(data []byte, role string) error {
	b := controlBudget(65536)
	return b.check(data, role, 0)
}

type controlBudget int

func controlFields(raw []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, errors.New("expected a JSON control object")
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || fields[name] != nil {
			return nil, errors.New("invalid or duplicate JSON control field")
		}
		var value json.RawMessage
		if err = d.Decode(&value); err != nil {
			return nil, err
		}
		fields[name] = value
	}
	_, err := d.Token()
	return fields, err
}

func (b *controlBudget) check(raw []byte, kind string, depth int) error {
	return b.checkScope(raw, kind, depth, nil)
}

func (b *controlBudget) checkScope(raw []byte, kind string, depth int, scope *JSONQueryScope) error {
	if depth >= 64 || *b <= 0 {
		return errors.New("JSON control limit exceeded")
	}
	*b--
	fields, err := controlFields(raw)
	if err != nil {
		return fmt.Errorf("invalid JSON control (%s): %w", kind, err)
	}
	var name string
	if json.Unmarshal(fields["@class"], &name) != nil || strings.TrimSpace(name) == "" {
		return errors.New("JSON control requires @class")
	}
	name = strings.TrimPrefix(name, "util.")
	if err := b.checkQueryScope(name, kind, fields, scope); err != nil {
		return err
	}
	if err := checkWriteOperands(name, fields); err != nil {
		return err
	}
	if err := b.checkOperationOperands(name, fields, depth); err != nil {
		return err
	}
	// An application filter may emit a built-in event class. Only an
	// event subscription or its transformer can evaluate one.
	switch name {
	case "filter.MapEventFilter", "filter.CacheEventFilter", "filter.MapEventTransformerFilter", "filter.ValueChangeEventFilter":
		if kind != "event" {
			return fmt.Errorf("%s requires an event subscription", name)
		}
	}
	if err := checkEventMasks(name, fields); err != nil {
		return err
	}
	if kind == "event" || kind == "query" {
		kind = "filter"
	}
	category := controlCategory(name, kind)
	switch category {
	case "processor", "filter", "extractor", "aggregator", "comparator", "transformer", "updater", "manipulator":
		if kind != "" && kind != category {
			return fmt.Errorf("expected JSON %s, got %s", kind, name)
		}
	}
	if err := b.checkOrder(name, fields, depth); err != nil {
		return err
	}
	for _, field := range requiredChildren[name] {
		role := field
		if name == "filter.MapEventTransformerFilter" && field == "filter" {
			role = "event"
		}
		if err := b.check(fields[field], role, depth+1); err != nil {
			return fmt.Errorf("%s.%s: %w", name, field, err)
		}
	}
	switch name {
	case "filter.MapEventFilter", "filter.CacheEventFilter", "aggregator.GroupAggregator":
		// Optional filters are omitted. A supplied filter that encodes
		// as null must never silently widen the selection.
		if v := fields["filter"]; v != nil {
			return b.check(v, "filter", depth+1)
		}
	}
	if rule, ok := arrayChildren[name]; ok {
		var items []json.RawMessage
		if err := json.Unmarshal(fields[rule.kind+"s"], &items); err != nil || items == nil || len(items) < rule.min || rule.exact && len(items) != rule.min || len(items) > int(*b) {
			return fmt.Errorf("invalid JSON %s children", name)
		}
		for _, item := range items {
			if err := b.check(item, rule.kind, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// Natural order omits the delegate. A supplied comparator, including one
// nested in a frozen page or an aggregate, must survive encoding intact.
func (b *controlBudget) checkOrder(name string, fields map[string]json.RawMessage, depth int) error {
	switch name {
	case "extractor.UniversalExtractor":
		var property string
		if json.Unmarshal(fields["name"], &property) != nil || strings.TrimSpace(property) == "" {
			return errors.New("universal extractor requires a name")
		}
	case "comparator.SafeComparator", "comparator.InverseComparator", "comparator.EntryComparator",
		"extractor.ComparisonValueExtractor", "filter.LimitFilter", "aggregator.TopNAggregator",
		"aggregator.ComparableMin", "aggregator.ComparableMax":
		if child := fields["comparator"]; child != nil {
			if err := b.check(child, "comparator", depth+1); err != nil {
				return fmt.Errorf("%s.comparator: %w", name, err)
			}
		}
	}
	return nil
}
