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

func TestLiveAggregateInputs(t *testing.T) {
	runAggregationCases(t, "aggregate-inputs", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "a", int32(0))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		id := e.Identity[int32]()
		op := a.Priority(0, 0, 0, a.Composite(a.Count(), a.Min(id)))
		pair, err := c.Aggregate(ctx, m, op)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*pair).To(gomega.HaveLen(2))
		g.Expect((*pair)[0]).To(gomega.BeNumerically("==", 1))
		g.Expect((*pair)[1]).To(gomega.BeNumerically("==", 0))
		v, err := c.AggregateKeys(ctx, m, []string{}, a.Min(id))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(v).To(gomega.BeNil())
		groups, err := c.Aggregate(ctx, m, a.GroupBy(id, a.Count()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(groups.Entries).To(gomega.HaveLen(1))
		g.Expect(groups.Entries[0].Key).To(gomega.Equal(int32(0)))
		g.Expect(groups.Entries[0].Value).To(gomega.Equal(int64(1)))
	})
}
