/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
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

func TestLiveKeyPriming(t *testing.T) {
	runAggregationCases(t, "key-priming", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		put := func(key string, value any) {
			_, err := m.Put(ctx, key, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		put("a", int32(7))
		put("mapped", nil)
		listen := func(prime bool) (c.MapListener[string, any], <-chan c.MapEvent[string, any]) {
			events := make(chan c.MapEvent[string, any], 24)
			l := c.NewMapListener[string, any]().OnAny(func(e c.MapEvent[string, any]) { events <- e })
			if prime {
				l.SetPriming()
			}
			return l, events
		}
		expect := func(events <-chan c.MapEvent[string, any], key string, prime bool, n int) {
			t.Helper()
			var e c.MapEvent[string, any]
			g.Eventually(events, "8s").Should(gomega.Receive(&e))
			g.Expect(e.Key()).To(gomega.HaveValue(gomega.Equal(key)))
			g.Expect(e.IsPriming()).To(gomega.Equal(prime))
			g.Expect(e.Type()).To(gomega.Equal(c.EntryUpdated))
			if !prime {
				g.Expect(e.OldValue()).To(gomega.HaveValue(gomega.BeNumerically("==", n-1)))
			}
			if n != 0 {
				g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.BeNumerically("==", n)))
			}
		}
		ordinary, updates := listen(false)
		first, initial := listen(true)
		second, another := listen(true)
		g.Expect(m.AddKeyListenerLite(ctx, ordinary, "a")).To(gomega.Succeed())
		g.Expect(m.AddKeyListener(ctx, first, "a")).To(gomega.Succeed())
		expect(initial, "a", true, 7)
		g.Expect(m.AddKeyListener(ctx, first, "a")).To(gomega.Succeed())
		expect(initial, "a", true, 7)
		group := f.InKeySet(f.Always(), "a", "mapped", "missing")
		g.Expect(m.AddFilterListenerLite(ctx, second, group)).To(gomega.Succeed())
		expect(another, "a", true, 7)
		expect(another, "mapped", true, 0)
		expect(another, "missing", true, 0)
		g.Expect(m.ContainsKey(ctx, "mapped")).To(gomega.BeTrue())
		g.Expect(m.ContainsKey(ctx, "missing")).To(gomega.BeFalse())
		put("a", int32(8))
		expect(updates, "a", false, 8)
		expect(initial, "a", false, 8)
		expect(another, "a", false, 8)
		g.Expect(m.RemoveFilterListener(ctx, second, group)).To(gomega.Succeed())
		g.Expect(m.RemoveKeyListener(ctx, first, "a")).To(gomega.Succeed())
		put("a", int32(9))
		expect(updates, "a", false, 9)
		g.Expect(m.RemoveKeyListener(ctx, ordinary, "a")).To(gomega.Succeed())
		g.Expect(another).NotTo(gomega.Receive())
		g.Expect(initial).NotTo(gomega.Receive())
		g.Expect(m.AddFilterListener(ctx, second, f.InKeySet[string](nil))).To(gomega.Succeed())
		g.Expect(m.AddFilterListener(ctx, second, f.InKeySet(f.Never(), "a"))).To(gomega.HaveOccurred())
		g.Expect(m.AddListener(ctx, second)).To(gomega.HaveOccurred())
		g.Expect(m.Size(ctx)).To(gomega.Equal(2))
	})
}
