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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveNullableRepair(t *testing.T) {
	runAggregationCases(t, "nullable-repair", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		for k, v := range map[string]any{"z": int32(0), "n": nil, "a": int32(7), "outside": int32(2)} {
			_, err := m.Put(ctx, k, v)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		keys := []string{"n", "missing", "z", "a", "n"}
		rows, err := c.ReconcileRows(ctx, m, nil, keys)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(3))
		g.Expect(rows[0].Key).To(gomega.Equal("n"))
		g.Expect(rows[0].Value).To(gomega.BeNil())
		g.Expect(rows[1].Key).To(gomega.Equal("z"))
		g.Expect(rows[1].Value).To(gomega.HaveValue(gomega.BeNumerically("==", 0)))
		g.Expect(rows[2].Key).To(gomega.Equal("a"))
		g.Expect(rows[2].Value).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
		g.Expect(c.ReconcileRows(ctx, m, filters.Never(), keys)).To(gomega.BeEmpty())
		g.Expect(c.ReconcileRows(ctx, m, nil, nil)).To(gomega.BeEmpty())
		found, err := c.ReconcileEntries(ctx, m, filters.Always(), keys)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(found).To(gomega.HaveLen(3))
		g.Expect(found).To(gomega.HaveKeyWithValue("n", gomega.BeNil()))
		g.Expect(found["z"]).To(gomega.BeNumerically("==", 0))
		g.Expect(m.Size(ctx)).To(gomega.Equal(4))
	})
}
