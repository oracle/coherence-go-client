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
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveMembershipOperands(t *testing.T) {
	runAggregationCases(t, "membership-args", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		check := func(pred filters.Filter, want int64) {
			t.Helper()
			g.Expect(c.AggregateFilter(ctx, m, pred, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(want)))
		}
		_, err := m.Put(ctx, "one", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		id := extractors.Identity[int32]()
		check(filters.In(id, nil), 0)
		check(filters.In(id, []int32{}), 0)
		check(filters.In(id, []int32{7}), 1)
		_, err = m.Put(ctx, "one", []any{"one", "two"})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		values := extractors.Identity[any]()
		check(filters.ContainsAll(values), 1)
		check(filters.ContainsAny(values), 0)
		check(filters.ContainsAny(values, "one"), 1)
		check(filters.Always(), 1)
	})
}
