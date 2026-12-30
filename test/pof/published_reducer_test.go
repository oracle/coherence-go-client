/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// This strict qualification is separate from the historical release matrix.
// oracle/coherence#259 affects serialization of empty final reductions.
func TestPublishedEmptyReducers(t *testing.T) {
	if os.Getenv("GO_POF_VERIFY_EMPTY_REDUCERS") != "1" {
		t.Skip("requires a qualified Java publication")
	}
	if os.Getenv("GO_POF_TEST_ADDRESS") == "" {
		t.Fatal("missing split fixture address")
	}
	runAggregationCases(t, "empty-reducers", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		id := e.Identity[string]()
		single := a.Reduce[string](id)
		multi := a.Reducer[string](e.MultiOf(id, id))
		wrapped := a.Priority(0, 0, 0, single)
		nested := a.Composite(wrapped, multi, a.Count())
		for _, selection := range []string{"empty-cache", "no-match", "empty-keys"} {
			if selection == "no-match" {
				_, err := m.Put(ctx, "key", "value")
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			empty := gomega.HaveValue(gomega.HaveField("Entries", gomega.BeEmpty()))
			g.Expect(emptyReduction(ctx, m, selection, single)).To(empty)
			g.Expect(emptyReduction(ctx, m, selection, multi)).To(empty)
			g.Expect(emptyReduction(ctx, m, selection, wrapped)).To(empty)
			parts, err := emptyReduction(ctx, m, selection, nested)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(parts).To(gomega.HaveValue(gomega.HaveLen(3)))
			for _, part := range (*parts)[:2] {
				if format == "pof" {
					g.Expect(part).To(gomega.Equal(pof.ResultMap{}))
				} else {
					g.Expect(part).To(gomega.HaveKeyWithValue("entries", []any{}))
				}
			}
			g.Expect((*parts)[2]).To(gomega.BeNumerically("==", 0))
			t.Logf("%s passed Reduce, Reducer, Priority and Composite", selection)
		}
		g.Expect(c.Aggregate(ctx, m, single)).To(gomega.HaveValue(gomega.HaveField("Entries", gomega.Equal([]a.Entry[string, string]{{Key: "key", Value: "value"}}))))
		g.Expect(c.AggregateKeys(ctx, m, []string{"key"}, multi)).To(gomega.HaveValue(gomega.HaveField("Entries", gomega.Equal([]a.Entry[string, []any]{{Key: "key", Value: []any{"value", "value"}}}))))
		g.Expect(m.Get(ctx, "key")).To(gomega.HaveValue(gomega.Equal("value")))
	})
}

func emptyReduction[R any](ctx context.Context, m c.NamedMap[string, any], selection string, agg a.Aggregator[R]) (*R, error) {
	switch selection {
	case "no-match":
		return c.AggregateFilter(ctx, m, filters.Equal(e.Identity[string](), "absent"), agg)
	case "empty-keys":
		return c.AggregateKeys(ctx, m, []string{}, agg)
	default:
		return c.Aggregate(ctx, m, agg)
	}
}
