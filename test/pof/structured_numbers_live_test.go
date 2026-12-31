/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

func TestLiveStructuredNumbers(t *testing.T) {
	runAggregationCases(t, "structured-numbers", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		const base = int64(1 << 53)
		for i, k := range []string{"a", "b"} {
			var value any = base + int64(i)
			if format == "json" {
				value = map[string]any{"n": value}
			}
			_, err := m.Put(ctx, k, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		if format == "json" {
			id := e.Identity[map[string]any]()
			set, err := c.Aggregate(ctx, m, a.Distinct(id))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(*set).To(gomega.ConsistOf(map[string]any{"n": json.Number("9007199254740992")}, map[string]any{"n": json.Number("9007199254740993")}))
			reduced, err := c.Aggregate(ctx, m, a.Priority(0, 0, 0, a.Reduce[string](id)))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(reduced.Entries).To(gomega.HaveLen(2))
			want := map[string]json.Number{"a": "9007199254740992", "b": "9007199254740993"}
			for _, entry := range reduced.Entries {
				g.Expect(entry.Value["n"]).To(gomega.Equal(want[entry.Key]))
			}
		} else {
			g.Expect(c.Aggregate(ctx, m, a.Distinct(e.Identity[int64]()))).To(gomega.HaveValue(gomega.ConsistOf(base, base+1)))
		}
		g.Expect(c.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
	})
}
