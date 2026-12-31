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
)

func TestLiveAggregateShapes(t *testing.T) {
	runAggregationCases(t, "aggregate-shapes", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		id := e.Identity[int32]()
		pair := a.Priority(0, 0, 0, a.Composite(a.Count(), a.Min(id)))
		empty, err := c.Aggregate(ctx, m, pair)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*empty).To(gomega.HaveLen(2))
		g.Expect((*empty)[0]).To(gomega.BeNumerically("==", 0))
		g.Expect((*empty)[1]).To(gomega.BeNil())
		for k, v := range map[string]int32{"a": 1, "b": 2, "c": 2} {
			_, err = m.Put(ctx, k, v)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		g.Expect(c.Aggregate(ctx, m, a.TopValues(id, 1))).To(gomega.HaveValue(gomega.Equal([]int32{2})))
		byValue, err := c.Aggregate(ctx, m, a.GroupBy(id, pair))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(byValue.Entries).To(gomega.HaveLen(2))
		for _, entry := range byValue.Entries {
			g.Expect(entry.Value).To(gomega.HaveLen(2))
			g.Expect(entry.Value[0]).To(gomega.BeNumerically("==", entry.Key))
			g.Expect(entry.Value[1]).To(gomega.BeNumerically("==", entry.Key))
		}
		subset, err := c.AggregateKeys(ctx, m, []string{"a", "missing"}, a.Reduce[string](id))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(subset.Entries).To(gomega.HaveLen(1))
		g.Expect(subset.Entries[0].Key).To(gomega.Equal("a"))
		g.Expect(subset.Entries[0].Value).To(gomega.Equal(int32(1)))
	})
}
