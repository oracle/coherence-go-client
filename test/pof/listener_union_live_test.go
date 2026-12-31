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
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveListenerUnion(t *testing.T) {
	runAggregationCases(t, "listener-union", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		events := make(chan string, 8)
		l := c.NewMapListener[string, any]().OnAny(func(e c.MapEvent[string, any]) {
			k, err := e.Key()
			if err != nil || k == nil {
				events <- "missing"
				return
			}
			events <- *k
		})
		a, b := f.Always(), f.Always()
		g.Expect(m.AddFilterListener(ctx, l, a)).To(gomega.Succeed())
		g.Expect(m.AddFilterListener(ctx, l, b)).To(gomega.Succeed())
		put := func(k string) {
			_, err := m.Put(ctx, k, int32(7))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Eventually(events, "10s").Should(gomega.Receive(gomega.Equal(k)))
		}
		put("first")
		g.Expect(m.RemoveFilterListener(ctx, l, a)).To(gomega.Succeed())
		put("remaining")
		g.Expect(m.RemoveFilterListener(ctx, l, b)).To(gomega.Succeed())
	})
}
