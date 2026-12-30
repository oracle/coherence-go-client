/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveProposedWrites(t *testing.T) {
	runAggregationCases(t, "proposed", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		other, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer other.Close()
		source, err := c.GetNamedMap[string, int32](other, peer.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = peer.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.PutAll(ctx, map[string]any{"low": int32(2), "member": int32(12), "outside": int32(15)})).To(gomega.Succeed())
		keys := []string{"low", "new", "member", "null"}
		scope := filters.And(filters.In(e.Key[string](), keys), filters.Between(e.Identity[int32](), int32(10), int32(20)))
		w, err := c.NewProposedQueryCache(ctx, source, scope)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		keys[0] = "outside"
		g.Expect(w.View().Size()).To(gomega.Equal(1))
		check := func(k string, want int) {
			t.Helper()
			v, err := peer.Get(ctx, k)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(*v).To(gomega.BeNumerically("==", want))
		}
		g.Expect(w.Put(ctx, "new", 10)).To(gomega.BeTrue())
		g.Expect(w.Put(ctx, "low", 20)).To(gomega.BeTrue())
		g.Expect(w.Put(ctx, "null", 11)).To(gomega.BeTrue())
		g.Expect(w.Put(ctx, "outside", 12)).To(gomega.BeFalse())
		_, err = w.Put(ctx, "member", 9)
		g.Expect(err).To(gomega.MatchError(c.ErrViewProposal))
		check("member", 12)
		_, err = w.PutAll(ctx, []c.Entry[string, int32]{{Key: "member", Value: 15}, {Key: "low", Value: 21}})
		g.Expect(err).To(gomega.MatchError(c.ErrViewProposal))
		check("member", 12)
		check("low", 20)
		check("null", 11)
		check("outside", 15)
		g.Expect(w.PutAll(ctx, []c.Entry[string, int32]{{Key: "member", Value: 15}, {Key: "outside", Value: 15}, {Key: "new", Value: 18}})).To(gomega.Equal([]bool{true, false, true}))
		check("member", 15)
		check("new", 18)
		// Race another writer. Neither order should cause a stale-image veto.
		done := make(chan error, 1)
		go func() { _, err := peer.Put(ctx, "low", int32(1)); done <- err }()
		g.Expect(w.Put(ctx, "low", 13)).To(gomega.BeTrue())
		g.Expect(<-done).NotTo(gomega.HaveOccurred())
		_, err = peer.Put(ctx, "low", int32(1))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(w.Remove(ctx, "low")).To(gomega.BeFalse())
		check("low", 1)
		g.Expect(w.Put(ctx, "low", 16)).To(gomega.BeTrue())
		check("low", 16)
		g.Expect(w.Remove(ctx, "new")).To(gomega.BeTrue())
		g.Expect(peer.ContainsKey(ctx, "new")).To(gomega.BeFalse())
		g.Eventually(func() int { size, _ := w.View().Size(); return size }, "5s").Should(gomega.Equal(3))
	})
}
