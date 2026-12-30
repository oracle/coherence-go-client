/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"iter"
	"os"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveLocalSelections(t *testing.T) {
	runAggregationCases(t, "local-selection", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		source, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(7)})).To(gomega.Succeed())
		_, err = m.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		values, err := c.NewContinuousQueryCache(ctx, source, filters.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer values.Close()
		index, err := values.Index(4096)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer index.Close()
		g.Expect(index.Keys(nil)).To(gomega.Equal([]string{"null"}))
		seven := int32(7)
		g.Expect(index.Keys(&seven)).To(gomega.ConsistOf("a", "b"))
		keys, err := c.NewContinuousKeySet(ctx, source, filters.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer keys.Close()
		projected, err := c.NewProjectedQueryCache(ctx, source, filters.Always(), func(_ context.Context, v *int32) (*int32, error) {
			if v == nil {
				return nil, nil
			}
			n := *v % 2
			return &n, nil
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer projected.Close()
		rows, err := projected.SelectOrdered(func(_ string, n *int32) bool { return n != nil }, nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(2))
		g.Expect(rows[0].Key).To(gomega.Equal("a"))
		g.Expect(rows[1].Key).To(gomega.Equal("b"))
		next, stop := iter.Pull2(values.ChangesForKey(ctx, "a", 2, 256))
		defer stop()
		changes, end := iter.Pull2(projected.ChangesWhere(ctx, func(k string, n *int32) bool { return k == "a" && n != nil && *n == 1 }, 8, 256))
		defer end()
		members, done := iter.Pull2(keys.ChangesWhere(ctx, func(k string) bool { return k == "a" }, 8, 256))
		defer done()
		for _, kind := range []c.ViewChangeKind{c.ViewInsert, c.ViewSynchronized} {
			for _, pull := range []func() (c.ViewChange[string, int32], error, bool){next, changes} {
				item, err, ok := pull()
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(ok).To(gomega.BeTrue())
				g.Expect(item.Kind).To(gomega.Equal(kind))
			}
			member, err, _ := members()
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(member.Kind).To(gomega.Equal(kind))
		}
		_, err = m.Put(ctx, "a", int32(8))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		update, err, _ := next()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(update.Kind).To(gomega.Equal(c.ViewUpdate))
		g.Expect(index.Keys(&seven)).To(gomega.Equal([]string{"b"}))
		exit, err, _ := changes()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(exit.Kind).To(gomega.Equal(c.ViewDelete))
		g.Expect(exit.OldValue).To(gomega.HaveValue(gomega.Equal(int32(1))))
		g.Expect(exit.NewValue).To(gomega.BeNil())
		_, err = m.Remove(ctx, "a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		gone, err, _ := members()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(gone.Kind).To(gomega.Equal(c.ViewDelete))
	})
}
