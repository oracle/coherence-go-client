/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package indexcheck checks server-side index use for a single predicate.
package indexcheck

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// State distinguishes an unordered index from a lookup that found no index.
type State string

const (
	Absent    State = "absent"
	Ordered   State = "ordered"
	Unordered State = "unordered"
)

// Check observes the plan using JSON, then checks the actual keys through the
// original handle. An empty property name selects the identity extractor.
func Check[K cmp.Ordered, V any](ctx context.Context, source, observer coherence.NamedMap[K, V], predicate filters.Filter, property string, state State, total int, want ...K) error {
	opts := observer.GetSession().GetOptions()
	if observer.Name() != source.Name() || opts.Scope != source.GetSession().GetOptions().Scope || opts.Format != "json" {
		return fmt.Errorf("expected a JSON observer of the same cache and scope")
	}
	for _, kind := range []string{aggregators.Explain, aggregators.Trace} {
		record, err := coherence.AggregateFilter(ctx, observer, predicate, aggregators.QueryRecorder(kind))
		if err != nil {
			return fmt.Errorf("%s: %w", kind, err)
		}
		data, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if err = validate(data, kind, property, state, total, len(want)); err != nil {
			return fmt.Errorf("%s %q (%s): %w\n%s", kind, property, state, err, data)
		}
	}
	var got []K
	for key, err := range coherence.StreamKeys(ctx, source, predicate) {
		if err != nil {
			return err
		}
		got = append(got, key)
	}
	slices.Sort(got)
	expected := slices.Clone(want)
	slices.Sort(expected)
	if !slices.Equal(got, expected) {
		return fmt.Errorf("%q (%s): keys %v, want %v", property, state, got, expected)
	}
	return nil
}

type lookup struct {
	Extractor string
	Index     *string
	Ordered   *bool
}

func (l lookup) matches(property string) bool {
	if property == "" {
		return l.Extractor == "IdentityExtractor" || l.Extractor == "{id}"
	}
	return l.Extractor == property || l.Extractor == "."+property
}

func (l lookup) valid(state State) bool {
	if l.Ordered == nil || *l.Ordered != (state == Ordered) {
		return false
	}
	if state == Absent {
		return l.Index == nil
	}
	return l.Index != nil && (strings.HasPrefix(*l.Index, "Simple:") || strings.HasPrefix(*l.Index, "Partitioned:"))
}

type step struct {
	IndexLookupRecords []lookup
	KeySetSizePre      *int
	KeySetSizePost     *int
}

func validate(data []byte, kind, property string, state State, total, matched int) error {
	var plan struct {
		Type    struct{ Enum string }
		Results []struct{ Steps []step }
	}
	if err := json.Unmarshal(data, &plan); err != nil {
		return err
	}
	if plan.Type.Enum != kind || len(plan.Results) == 0 {
		return fmt.Errorf("expected nonempty %s results", kind)
	}
	// Coherence merges equivalent partials and omits empty ones. Count each
	// matching lookup step once, excluding any subsequent entry scan.
	var before, after int
	for i, part := range plan.Results {
		found := false
		for _, s := range part.Steps {
			used := false
			for _, l := range s.IndexLookupRecords {
				if !l.matches(property) {
					continue
				}
				if !l.valid(state) {
					return fmt.Errorf("partial %d: unexpected index for %s", i, l.Extractor)
				}
				used = true
			}
			if !used {
				continue
			}
			found = true
			if s.KeySetSizePre == nil || *s.KeySetSizePre < 0 || *s.KeySetSizePre > total-before {
				return fmt.Errorf("partial %d: invalid candidate count", i)
			}
			before += *s.KeySetSizePre
			// EXPLAIN estimates the cost. Only TRACE reports actual reduction.
			if kind == aggregators.Trace {
				if s.KeySetSizePost == nil || *s.KeySetSizePost < 0 || *s.KeySetSizePost > *s.KeySetSizePre {
					return fmt.Errorf("partial %d: invalid post-lookup count", i)
				}
				if state == Absent && *s.KeySetSizePost != *s.KeySetSizePre {
					return fmt.Errorf("partial %d: reduced candidates without an index", i)
				}
				after += *s.KeySetSizePost
			}
		}
		if !found {
			return fmt.Errorf("partial %d: missing lookup", i)
		}
	}
	if before != total {
		return fmt.Errorf("lookup started with %d candidates, want %d", before, total)
	}
	if kind == aggregators.Trace && state != Absent && after != matched {
		return fmt.Errorf("lookup retained %d candidates, want %d", after, matched)
	}
	return nil
}
