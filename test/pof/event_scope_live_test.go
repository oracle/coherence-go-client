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
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

func TestLiveEventScope(t *testing.T) {
	runAggregationCases(t, "event-scope", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		ev := f.NewEventFilterFromMask(f.MaskInserted)
		events := make(chan struct{}, 1)
		listener := c.NewMapListener[string, any]().OnInserted(func(c.MapEvent[string, any]) { events <- struct{}{} })
		g.Expect(m.AddFilterListener(ctx, listener, ev)).To(gomega.Succeed())
		_, err := m.Put(ctx, "one", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Eventually(events, "10s").Should(gomega.Receive())
		g.Expect(m.RemoveFilterListener(ctx, listener, ev)).To(gomega.Succeed())
		for _, bad := range []f.Filter{ev, f.Not(ev)} {
			_, err = c.AggregateFilter(ctx, m, bad, a.Count())
			g.Expect(err).To(gomega.HaveOccurred())
			g.Expect(c.InvokeAllFilterBlind(ctx, m, bad, p.Nop())).To(gomega.HaveOccurred())
			_, err = c.Invoke[string, any, any](ctx, m, "one", p.ConditionalPut(bad, 42))
			g.Expect(err).To(gomega.HaveOccurred())
		}
		g.Expect(m.Get(ctx, "one")).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
		g.Expect(c.AggregateFilter(ctx, m, f.Always(), a.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
	})
}
