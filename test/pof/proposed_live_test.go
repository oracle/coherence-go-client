/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"os"
	"testing"
	"time"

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

type proposedProduct struct {
	Owner string `json:"owner"`
	Rank  int32  `json:"rank"`
}

func checkRecordProposals(t *testing.T, ctx context.Context, name, format string) {
	t.Helper()
	g := gomega.NewWithT(t)
	options := []func(*c.SessionOptions){c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format)}
	owner := e.Extract[string]("owner")
	rank := filters.Between(e.Extract[int32]("rank"), int32(10), int32(20))
	if format == "pof" {
		var reg pof.Registry
		g.Expect(pof.Register(&reg, 10002, 2, func(w *pof.Writer, p proposedProduct) {
			w.Write(0, p.Owner)
			w.Write(1, int64(p.Rank))
			w.Write(2, "EUR")
		}, func(r *pof.Reader) proposedProduct {
			return proposedProduct{pof.Read[string](r, 0), int32(pof.Read[int64](r, 1))}
		})).To(gomega.Succeed())
		options = append(options, c.WithPOFRegistry(&reg))
		owner = e.Pof[string](0)
		rank = filters.Between(e.Pof[int64](1), int64(10), int64(20))
	}
	open := func() c.NamedMap[string, proposedProduct] {
		s, err := c.NewSession(ctx, options...)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		return mustProposalMap(t, s, name)
	}
	source, peer := open(), open()
	_, err := peer.Put(ctx, "low", proposedProduct{"Ada", 3})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	scope := filters.All(filters.In(e.Key[string](), []string{"low", "new", "null"}), filters.Equal(owner, "Ada"), rank)
	w, err := c.NewProposedRecordQueryCache(ctx, source, scope)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer w.Close()
	valid := proposedProduct{"Ada", 12}
	g.Expect(w.Put(ctx, "new", valid)).To(gomega.BeTrue())
	g.Expect(w.Put(ctx, "low", valid)).To(gomega.BeTrue())
	g.Expect(w.Put(ctx, "null", valid)).To(gomega.BeTrue())
	g.Expect(w.Put(ctx, "out", valid)).To(gomega.BeFalse())
	_, err = w.PutWithExpiry(ctx, "new", valid, time.Second)
	g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
	_, err = w.PutAll(ctx, []c.Entry[string, proposedProduct]{{Key: "low", Value: proposedProduct{"Ada", 19}}, {Key: "new", Value: proposedProduct{"Bob", 12}}})
	g.Expect(err).To(gomega.MatchError(c.ErrViewProposal))
	g.Expect(peer.Get(ctx, "low")).To(gomega.HaveValue(gomega.Equal(valid)))
	g.Expect(peer.ContainsKey(ctx, "out")).To(gomega.BeFalse())
	g.Eventually(func() int { n, _ := w.View().Size(); return n }, "5s").Should(gomega.Equal(3))
	_, err = peer.Put(ctx, "new", proposedProduct{"Ada", 2})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(w.Remove(ctx, "new")).To(gomega.BeFalse())
	g.Expect(w.Put(ctx, "new", valid)).To(gomega.BeTrue())
	replacement := proposedProduct{"Ada", 19}
	g.Expect(w.PutReturning(ctx, "new", replacement)).To(gomega.Equal(c.ViewWriteResult[proposedProduct]{Applied: true, PreviousPresent: true, Previous: &valid}))
	g.Expect(w.RemoveReturning(ctx, "new")).To(gomega.Equal(c.ViewWriteResult[proposedProduct]{Applied: true, PreviousPresent: true, Previous: &replacement}))
	g.Expect(peer.ContainsKey(ctx, "new")).To(gomega.BeFalse())
}

func mustProposalMap(t *testing.T, s *c.Session, name string) c.NamedMap[string, proposedProduct] {
	t.Helper()
	m, err := c.GetNamedMap[string, proposedProduct](s, name)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLiveProposalExpiry(t *testing.T) {
	runAggregationCases(t, "proposal-expiry", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, store string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		source, err := c.GetNamedCache[string, int32](s, peer.Name(), c.WithExpiry(time.Second))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		match := filters.Greater(e.Identity[int32](), int32(0))
		w, err := c.NewProposedQueryCache(ctx, source, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		guarded, err := c.NewProposedQueryCache(ctx, source, filters.And(filters.Equal(e.Key[string](), "zero"), match))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer guarded.Close()
		_, err = guarded.Put(ctx, "zero", 1)
		g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
		g.Expect(peer.ContainsKey(ctx, "zero")).To(gomega.BeFalse())
		g.Expect(guarded.PutWithExpiry(ctx, "zero", 2, 0)).To(gomega.BeTrue())
		g.Expect(w.PutWithExpiry(ctx, "never", 3, c.ExpiryNever)).To(gomega.BeTrue())
		g.Expect(w.Put(ctx, "default", 4)).To(gomega.BeTrue())
		g.Expect(w.PutWithExpiry(ctx, "explicit", 5, time.Second)).To(gomega.BeTrue())
		for _, k := range []string{"default", "explicit"} {
			g.Expect(peer.ContainsKey(ctx, k)).To(gomega.BeTrue())
		}
		g.Eventually(func() int { size, _ := peer.Size(ctx); return size }, "6s").Should(gomega.Equal(2))
		for _, k := range []string{"never", "zero"} {
			g.Expect(peer.ContainsKey(ctx, k)).To(gomega.BeTrue())
		}
		guarded.Close()
		w.Close()
		if format == "json" || store == "pof" {
			g.Expect(peer.Clear(ctx)).To(gomega.Succeed())
			_, err = peer.Put(ctx, "null", nil)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			checkRecordProposals(t, ctx, peer.Name(), format)
		}
	})
}
