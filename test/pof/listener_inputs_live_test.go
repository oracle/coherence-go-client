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

func TestLiveListenerInputs(t *testing.T) {
	runAggregationCases(t, "listener-inputs", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		l := c.NewMapListener[string, any]()
		g.Expect(m.AddFilterListenerLite(ctx, l, f.NewEventFilterFromMask(64))).To(gomega.HaveOccurred())
		var missing *f.MapEventFilter
		g.Expect(m.RemoveFilterListener(ctx, l, missing)).To(gomega.HaveOccurred())
		ev := f.NewEventFilterFromMask(f.MaskInserted)
		first := make(chan struct{}, 1)
		l.OnInserted(func(c.MapEvent[string, any]) { first <- struct{}{} })
		g.Expect(m.AddFilterListener(ctx, l, ev)).To(gomega.Succeed())
		g.Expect(m.AddFilterListener(ctx, c.NewMapListener[string, any](), missing)).To(gomega.HaveOccurred())
		_, err := m.Put(ctx, "a", int32(1))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Eventually(first, "10s").Should(gomega.Receive())
		g.Expect(m.RemoveFilterListener(ctx, l, ev)).To(gomega.Succeed())
		g.Expect(m.AddListenerLite(ctx, l)).To(gomega.Succeed())
		g.Expect(m.RemoveListener(ctx, l)).To(gomega.Succeed())
	})
}
