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
	cost, err := Observe(ctx, source, observer, predicate, property, state, total, want...)
	if err != nil {
		return err
	}
	return cost.Check(state, total, len(want))
}

// Cost separates the recorder's lookup from any subsequent entry scan.
type Cost struct {
	Retained    int
	Scanned     int
	ScanMatches int
}

// Check requires either a direct index lookup or, without an index, a full
// scan of the retained candidates that yields the expected matches.
func (c Cost) Check(state State, total, matched int) error {
	want := Cost{Retained: matched}
	if state == Absent {
		want = Cost{Retained: total, Scanned: total, ScanMatches: matched}
	}
	if c != want {
		return fmt.Errorf("lookup %+v, want %+v", c, want)
	}
	return nil
}

// Observe verifies both plans' metadata and the exact keys. The caller
// must check the lookup and scan counts against the expected distribution.
func Observe[K cmp.Ordered, V any](ctx context.Context, source, observer coherence.NamedMap[K, V], predicate filters.Filter, property string, state State, total int, want ...K) (Cost, error) {
	var cost Cost
	opts := observer.GetSession().GetOptions()
	if observer.Name() != source.Name() || opts.Scope != source.GetSession().GetOptions().Scope || opts.Format != "json" {
		return Cost{}, fmt.Errorf("expected a JSON observer of the same cache and scope")
	}
	for _, kind := range []string{aggregators.Explain, aggregators.Trace} {
		record, err := coherence.AggregateFilter(ctx, observer, predicate, aggregators.QueryRecorder(kind))
		if err != nil {
			return Cost{}, fmt.Errorf("%s: %w", kind, err)
		}
		data, err := json.Marshal(record)
		if err != nil {
			return Cost{}, err
		}
		if err = inspect(data, kind, property, state, total, &cost); err != nil {
			return Cost{}, fmt.Errorf("%s %q (%s): %w\n%s", kind, property, state, err, data)
		}
	}
	return cost, CheckKeys(ctx, source, predicate, want...)
}

// CheckKeys issues an ordinary query independently of QueryRecorder.
func CheckKeys[K cmp.Ordered, V any](ctx context.Context, source coherence.NamedMap[K, V], predicate filters.Filter, want ...K) error {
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
		return fmt.Errorf("keys %v, want %v", got, expected)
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

func (s step) validateLookup(property string, state State, remaining int) error {
	found := false
	for _, l := range s.IndexLookupRecords {
		if !l.matches(property) {
			continue
		}
		if !l.valid(state) {
			return fmt.Errorf("unexpected index for %s", l.Extractor)
		}
		found = true
	}
	if !found {
		return fmt.Errorf("missing lookup")
	}
	if s.KeySetSizePre == nil || *s.KeySetSizePre < 0 || *s.KeySetSizePre > remaining {
		return fmt.Errorf("invalid candidate count")
	}
	return nil
}

// A residual scan must start with exactly the candidates the lookup retained.
func (c *Cost) addTrace(lookup step, scans []step, state State) error {
	if lookup.KeySetSizePost == nil || *lookup.KeySetSizePost < 0 || *lookup.KeySetSizePost > *lookup.KeySetSizePre {
		return fmt.Errorf("invalid post-lookup count")
	}
	retained := *lookup.KeySetSizePost
	if state == Absent && retained != *lookup.KeySetSizePre {
		return fmt.Errorf("reduced candidates without an index")
	}
	c.Retained += retained
	if len(scans) == 0 {
		return nil
	}
	scan := scans[0]
	if scan.IndexLookupRecords == nil || len(scan.IndexLookupRecords) != 0 ||
		scan.KeySetSizePre == nil || *scan.KeySetSizePre != retained ||
		scan.KeySetSizePost == nil || *scan.KeySetSizePost < 0 || *scan.KeySetSizePost > retained {
		return fmt.Errorf("invalid residual scan")
	}
	c.Scanned += retained
	c.ScanMatches += *scan.KeySetSizePost
	return nil
}

func inspect(data []byte, kind, property string, state State, total int, cost *Cost) error {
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
	// Coherence merges equivalent partials and omits empty ones. A single
	// predicate has one lookup per partial and may have a residual scan.
	var before int
	for i, part := range plan.Results {
		steps := part.Steps
		if len(steps) != 1 && !(kind == aggregators.Trace && len(steps) == 2) {
			return fmt.Errorf("partial %d: unexpected %s step count %d", i, kind, len(steps))
		}
		if err := steps[0].validateLookup(property, state, total-before); err != nil {
			return fmt.Errorf("partial %d: %w", i, err)
		}
		before += *steps[0].KeySetSizePre
		// EXPLAIN estimates the cost. Only TRACE reports actual reduction.
		if kind == aggregators.Trace {
			if err := cost.addTrace(steps[0], steps[1:], state); err != nil {
				return fmt.Errorf("partial %d: %w", i, err)
			}
		}
	}
	if before != total {
		return fmt.Errorf("lookup started with %d candidates, want %d", before, total)
	}
	return nil
}
