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

func TestLiveListenerKeyOwnership(t *testing.T) {
	runAggregationCases(t, "listener-ownership", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		received := make(chan string, 4)
		observe := func(e c.MapEvent[string, any]) {
			k, err := e.Key()
			if err != nil || k == nil {
				received <- "missing"
				return
			}
			received <- *k
			*k = "changed"
		}
		one := c.NewMapListener[string, any]().OnAny(observe).OnInserted(observe)
		two := c.NewMapListener[string, any]().OnInserted(observe)
		g.Expect(m.AddKeyListener(ctx, one, "a")).To(gomega.Succeed())
		g.Expect(m.AddKeyListener(ctx, two, "a")).To(gomega.Succeed())
		_, err := m.Put(ctx, "a", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		for range 3 {
			g.Eventually(received, "10s").Should(gomega.Receive(gomega.Equal("a")))
		}
		g.Expect(m.RemoveKeyListener(ctx, one, "a")).To(gomega.Succeed())
		g.Expect(m.RemoveKeyListener(ctx, two, "a")).To(gomega.Succeed())
	})
}
