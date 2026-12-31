/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"testing"
)

func TestLiveQueryMembership(t *testing.T) {
	runAggregationCases(t, "query-membership", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		for _, k := range []string{"a", "b", "outside", "n"} {
			var value any = int32(7)
			if k == "n" {
				value = nil
			}
			_, err := m.Put(ctx, k, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		scope := f.InKeySet(f.Always(), "a", "b", "missing", "n")
		var keys []string
		for key, err := range c.StreamKeys(ctx, m, scope) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			keys = append(keys, key)
		}
		g.Expect(keys).To(gomega.ConsistOf("a", "b", "n"))
		var entries []string
		for row, err := range c.StreamEntries(ctx, m, scope) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			entries = append(entries, row.Key)
		}
		g.Expect(entries).To(gomega.ConsistOf(keys))
		var count, nulls int
		for v, err := range c.StreamValues(ctx, m, scope) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if v == nil {
				nulls++
			} else {
				g.Expect(*v).To(gomega.BeNumerically("==", 7))
			}
			count++
		}
		g.Expect(count).To(gomega.Equal(3))
		g.Expect(nulls).To(gomega.Equal(1))
		for row, err := range c.StreamEntries(ctx, m, f.InKeySet[string](nil)) {
			t.Fatalf("unexpected empty selection result %v, error %v", row, err)
		}
		g.Expect(m.Size(ctx)).To(gomega.Equal(4))
	})
}
