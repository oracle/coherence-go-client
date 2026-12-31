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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveLogicalIdentities(t *testing.T) {
	runAggregationCases(t, "logical", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		put := processors.ConditionalPut(filters.Always(), int32(99))
		check := func(a, b int32) {
			t.Helper()
			for k, v := range map[string]int32{"a": a, "b": b} {
				g.Expect(c.Invoke[string, any, int32](ctx, m, k, processors.ConditionalPutReturning(filters.Never(), int32(0)))).To(gomega.HaveValue(gomega.Equal(v)))
			}
		}
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(31)})).To(gomega.Succeed())
		count := func(f filters.Filter, n int64) {
			t.Helper()
			g.Expect(c.AggregateFilter(ctx, m, f, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(n)))
		}
		count(filters.Any(), 0)
		count(filters.All(), 2)
		count(filters.All(filters.All(), filters.Any()), 0)
		count(filters.Not(filters.Any()), 2)
		g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{}, put)).To(gomega.Succeed())
		g.Expect(c.InvokeAllFilterBlind(ctx, m, filters.Any(), put)).To(gomega.Succeed())
		check(7, 31)
		g.Expect(c.InvokeAllFilterBlind(ctx, m, filters.All(), put)).To(gomega.Succeed())
		check(99, 99)
	})
}
