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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveReducerSelection(t *testing.T) {
	runAggregationCases(t, "reduce-selection", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"a": "one", "b": "two"})).To(gomega.Succeed())
		id := e.Identity[string]()
		reduce := a.Reduce[string](id)
		keys := []string{"a", "absent"}
		expected := gomega.HaveValue(gomega.HaveField("Entries", gomega.Equal([]a.Entry[string, string]{{Key: "a", Value: "one"}})))
		g.Expect(c.AggregateKeys(ctx, m, keys, a.Priority(0, 0, 0, reduce))).To(expected)
		// Each composite child and each group has its own result map.
		parts, err := c.AggregateKeys(ctx, m, keys, a.Composite(reduce, reduce))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(parts).To(gomega.HaveValue(gomega.HaveLen(2)))
		groups, err := c.AggregateKeys(ctx, m, keys, a.GroupBy(id, reduce))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(groups.Entries).To(gomega.HaveLen(1))
		g.Expect(groups.Entries[0].Key).To(gomega.Equal("one"))
		g.Expect(&groups.Entries[0].Value).To(expected)
		v, err := c.NewContinuousQueryCache(ctx, m, filters.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer v.Close()
		g.Expect(c.AggregateViewKeys(ctx, v, keys, reduce)).To(expected)
		g.Expect(c.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
	})
}
