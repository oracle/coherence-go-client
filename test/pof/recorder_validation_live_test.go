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
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveRecorderValidation(t *testing.T) {
	runAggregationCases(t, "recorder-validation", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		for _, k := range []string{"a", "b"} {
			_, err := m.Put(ctx, k, int32(1))
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		for _, mode := range []string{a.Explain, a.Trace} {
			plan, err := c.AggregateFilter(ctx, m, f.Always(), a.Record(mode))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(plan.Type.Enum).To(gomega.Equal(mode))
			g.Expect(plan.Results).NotTo(gomega.BeEmpty())
			var total int
			for _, part := range plan.Results {
				total += len(part.PartitionSet.Partitions())
			}
			g.Expect(total).To(gomega.Equal(int(plan.Results[0].PartitionSet.PartitionCount)))
			legacy, err := c.AggregateFilter(ctx, m, f.Always(), a.QueryRecorder(mode))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect((*legacy)["type"]).To(gomega.HaveKeyWithValue("enum", mode))
			g.Expect((*legacy)["results"]).NotTo(gomega.BeEmpty())
		}
		g.Expect(c.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
	})
}
