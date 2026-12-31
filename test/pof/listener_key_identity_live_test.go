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

func TestLiveListenerKeyIdentity(t *testing.T) {
	runAggregationCases(t, "listener-key-id", func(t *testing.T, ctx context.Context, s *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		if format == "json" {
			other, err := c.GetNamedMap[*string, any](s, m.Name()+"-pointer")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer func() { g.Expect(other.Destroy(ctx)).To(gomega.Succeed()) }()
			a, b := "value", "value"
			checkListenerIdentity(t, ctx, other, &a, &b)
		} else {
			checkListenerIdentity(t, ctx, m, "value", "value")
		}
	})
}
func checkListenerIdentity[K comparable](t *testing.T, ctx context.Context, m c.NamedMap[K, any], first, second K) {
	g := gomega.NewWithT(t)
	events := make(chan K, 4)
	l := c.NewMapListener[K, any]().OnAny(func(e c.MapEvent[K, any]) {
		k, err := e.Key()
		if err == nil && k != nil {
			events <- *k
		}
	})
	g.Expect(m.AddKeyListener(ctx, l, first)).To(gomega.Succeed())
	_, err := m.Put(ctx, second, int32(42))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Eventually(events, "10s").Should(gomega.Receive(gomega.Equal(second)))
	g.Expect(m.RemoveKeyListener(ctx, l, second)).To(gomega.Succeed())
	g.Expect(c.GetKeyListenerGroupMap(m)).To(gomega.BeEmpty())
}
