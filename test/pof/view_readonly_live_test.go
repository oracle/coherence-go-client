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
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveReadOnlyView(t *testing.T) {
	runAggregationCases(t, "read-only", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		checkNegotiated(t, s, format)
		m, err := c.GetNamedMap[string, int32](s, peer.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		w, err := c.NewWritableQueryCache(ctx, m, filters.Equal(extractors.Key[string](), "k"))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		g.Expect(w.Put(ctx, "k", 7)).To(gomega.BeTrue())
		view := w.View()
		g.Eventually(func() int { n, _ := view.Size(); return n }, "5s").Should(gomega.Equal(1))
		idx, err := view.Index(4096)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer idx.Close()
		next, stop := iter.Pull2(view.Changes(ctx, 10, 4096))
		defer stop()
		expect := func(kind c.ViewChangeKind) {
			t.Helper()
			change, e, ok := next()
			g.Expect(e).NotTo(gomega.HaveOccurred())
			g.Expect(ok).To(gomega.BeTrue())
			g.Expect(change.Kind).To(gomega.Equal(kind))
		}
		expect(c.ViewInsert)
		expect(c.ViewSynchronized)
		gen := view.Status().Generation
		alias := *w
		w.MakeReadOnly()
		g.Expect(alias.IsReadOnly()).To(gomega.BeTrue())
		g.Expect(alias.Clear(ctx)).To(gomega.MatchError(c.ErrViewReadOnly))
		_, err = w.Put(ctx, "k", 99)
		g.Expect(err).To(gomega.MatchError(c.ErrViewReadOnly))
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(int32(7))))
		eight := int32(8)
		_, err = peer.Put(ctx, "k", eight)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		expect(c.ViewUpdate)
		g.Expect(idx.Keys(&eight)).To(gomega.Equal([]string{"k"}))
		g.Expect(view.Status().Generation).To(gomega.Equal(gen))
		g.Expect(c.AggregateView(ctx, w, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
		positive := filters.Greater(extractors.Identity[int32](), int32(0))
		current, err := c.NewUpdatingQueryCache(ctx, m, positive)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer current.Close()
		current.MakeReadOnly()
		_, err = current.RemoveReturning(ctx, "k")
		g.Expect(err).To(gomega.MatchError(c.ErrViewReadOnly))
		proposed, err := c.NewProposedQueryCache(ctx, m, positive)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer proposed.Close()
		proposed.MakeReadOnly()
		_, err = proposed.PutWithExpiry(ctx, "k", 99, time.Minute)
		g.Expect(err).To(gomega.MatchError(c.ErrViewReadOnly))
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(eight)))
	})
}
