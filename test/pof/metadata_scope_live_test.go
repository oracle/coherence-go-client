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
)

// Live split members expose the default scope. TestMetadataScope exercises
// overlapping names in separate scopes without changing the server fixture.
func TestLiveScopedMetadata(t *testing.T) {
	runAggregationCases(t, "metadata", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.IsReady(ctx)).To(gomega.BeTrue())
		g.Expect(m.IsEmpty(ctx)).To(gomega.BeTrue())
		g.Expect(m.Size(ctx)).To(gomega.BeZero())
		_, err := m.Put(ctx, "key", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(m.IsEmpty(ctx)).To(gomega.BeFalse())
		g.Expect(m.Size(ctx)).To(gomega.Equal(1))
		g.Expect(m.ContainsKey(ctx, "key")).To(gomega.BeTrue())
	})
}
