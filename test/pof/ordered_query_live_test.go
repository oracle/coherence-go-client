/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"strings"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveOrderedQuery(t *testing.T) {
	runAggregationCases(t, "ordered-query", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		for k, v := range map[string]any{"a": int32(2), "b": int32(2), "c": nil, "d": int32(7)} {
			_, err := m.Put(ctx, k, v)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		scope := filters.InKeySet(nil, "c", "a", "b", "missing")
		limits := c.QueryLimits{MaxRows: 3, MaxBytes: 1024}
		type row = c.Entry[string, *any]
		ordered, err := c.QueryEntriesOrdered(ctx, m, scope, limits, func(a, b row) int {
			if a.Value == nil && b.Value != nil {
				return -1
			}
			if a.Value != nil && b.Value == nil {
				return 1
			}
			return 0
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ordered).To(gomega.HaveLen(3))
		g.Expect(ordered[0].Key).To(gomega.Equal("c"))
		g.Expect(ordered[0].Value).To(gomega.BeNil())
		g.Expect(ordered[1].Key).To(gomega.Equal("a"))
		g.Expect(ordered[2].Key).To(gomega.Equal("b"))
		for _, small := range []c.QueryLimits{{MaxRows: 2, MaxBytes: 1024}, {MaxRows: 3, MaxBytes: 1}} {
			failed, e := c.QueryEntriesOrdered(ctx, m, scope, small, nil)
			g.Expect(e).To(gomega.MatchError(c.ErrQueryLimit))
			g.Expect(failed).To(gomega.BeNil())
		}
		g.Expect(c.QueryEntriesOrdered(ctx, m, filters.Never(), limits, nil)).To(gomega.BeEmpty())
		rows, err := c.QueryEntriesBy(ctx, m, scope, limits, extractors.Key[string](), false)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var keys strings.Builder
		for _, r := range rows {
			keys.WriteString(r.Key)
		}
		g.Expect(keys.String()).To(gomega.Equal("cba"))
		g.Expect(m.Size(ctx)).To(gomega.Equal(4))
	})
}
