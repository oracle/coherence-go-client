/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveEmptySelection(t *testing.T) {
	runAggregationCases(t, "empty-selection", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(42)})).To(gomega.Succeed())
		id := extractors.Identity[int32]()
		put := processors.ConditionalPut(filters.Always(), int32(81))
		check := func(a, b int) {
			for k, want := range map[string]int{"a": a, "b": b} {
				v, err := m.Get(ctx, k)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(*v).To(gomega.BeNumerically("==", want))
			}
		}
		for _, keys := range [][]string{nil, {}} {
			g.Expect(<-m.GetAll(ctx, keys)).To(gomega.BeNil())
			g.Expect(<-c.InvokeAllKeys[string, any, any](ctx, m, keys, put)).To(gomega.BeNil())
			check(7, 42)
			g.Expect(c.InvokeAllKeysBlind(ctx, m, keys, put)).To(gomega.Succeed())
			check(7, 42)
			g.Expect(c.AggregateKeys(ctx, m, keys, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(0))))
			g.Expect(c.AggregateKeys(ctx, m, keys, a.Sum(id))).To(gomega.BeNil())
			result, err := c.AggregateKeys(ctx, m, keys, a.Composite(a.Count(), a.Sum(id)))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(*result).To(gomega.HaveLen(2))
			g.Expect((*result)[0]).To(gomega.BeNumerically("==", 0))
			g.Expect((*result)[1]).To(gomega.BeNil())
			g.Expect(c.AggregateKeys(ctx, m, keys, a.GroupBy(id, a.Count()))).To(gomega.HaveValue(gomega.HaveField("Entries", gomega.BeEmpty())))
		}
		g.Expect(c.AggregateKeys(ctx, m, []string{"b"}, a.Sum(id))).To(gomega.Equal(big.NewRat(42, 1)))
		g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"a"}, put)).To(gomega.Succeed())
		check(81, 42)
		g.Expect(c.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
		g.Expect(c.InvokeAllBlind(ctx, m, put)).To(gomega.Succeed())
		check(81, 81)
	})
}
