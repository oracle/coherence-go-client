/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveOrderInputs(t *testing.T) {
	runAggregationCases(t, "order-inputs", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		length := e.Extract[int32]("length()")
		bad := e.ExtractorComparator[int32](nil, true)
		g.Expect(c.AddIndexWithComparator(ctx, m, length, bad)).To(gomega.HaveOccurred())
		_, err := c.NewEntryPager(m, f.Always(), 2, c.OrderBy(bad))
		g.Expect(err).To(gomega.HaveOccurred())
		rejected := false
		for _, failure := range c.StreamEntries(ctx, m, f.Always(), c.OrderBy(bad)) {
			g.Expect(failure).To(gomega.HaveOccurred())
			rejected = true
		}
		g.Expect(rejected).To(gomega.BeTrue())
		g.Expect(m.PutAll(ctx, map[string]any{"a": "z", "b": "aaaa"})).To(gomega.Succeed())
		g.Expect(c.AddIndex(ctx, m, length, true)).To(gomega.Succeed())
		g.Expect(c.Aggregate(ctx, m, a.TopN[int32, string](length, false, 2))).To(gomega.HaveValue(gomega.Equal([]string{"aaaa", "z"})))
		g.Expect(c.RemoveIndex(ctx, m, length)).To(gomega.Succeed())
	})
}
