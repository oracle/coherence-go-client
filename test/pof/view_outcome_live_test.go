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
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveViewOutcomes(t *testing.T) {
	runAggregationCases(t, "write-results", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		m, err := c.GetNamedCache[string, int32](s, peer.Name(), c.WithExpiry(time.Minute))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = peer.Put(ctx, "k", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = peer.Put(ctx, "excluded", int32(91))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		w, err := c.NewWritableQueryCache(ctx, m, filters.Equal(e.Key[string](), "k"))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		type result = c.ViewWriteResult[int32]
		prior := func(v int32) result { return result{Applied: true, PreviousPresent: true, Previous: &v} }
		_, err = w.PutReturning(ctx, "k", 7)
		g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
		_, err = w.PutReturningWithExpiry(ctx, "k", 7, c.ExpiryNever)
		g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
		g.Expect(w.PutReturningWithExpiry(ctx, "k", 0, 0)).To(gomega.Equal(result{Applied: true, PreviousPresent: true}))
		g.Expect(w.PutReturningWithExpiry(ctx, "k", 19, 0)).To(gomega.Equal(prior(0)))
		g.Expect(w.PutReturningWithExpiry(ctx, "excluded", 8, 0)).To(gomega.Equal(result{}))
		g.Expect(w.RemoveReturning(ctx, "excluded")).To(gomega.Equal(result{}))
		g.Expect(m.Get(ctx, "excluded")).To(gomega.HaveValue(gomega.Equal(int32(91))))
		g.Expect(w.RemoveReturning(ctx, "k")).To(gomega.Equal(prior(19)))
		g.Expect(w.RemoveReturning(ctx, "k")).To(gomega.Equal(result{}))
		g.Expect(w.PutReturningWithExpiry(ctx, "k", 1, 0)).To(gomega.Equal(result{Applied: true}))
		// Concurrent transitions must form a chain through the actual previous values.
		type response struct {
			value  int32
			result result
			err    error
		}
		done := make(chan response, 2)
		for _, value := range []int32{2, 3} {
			go func(v int32) { res, err := w.PutReturningWithExpiry(ctx, "k", v, 0); done <- response{v, res, err} }(value)
		}
		a, b := <-done, <-done
		g.Expect(a.err).NotTo(gomega.HaveOccurred())
		g.Expect(b.err).NotTo(gomega.HaveOccurred())
		if a.result.Previous != nil && *a.result.Previous != 1 {
			a, b = b, a
		}
		g.Expect(a.result).To(gomega.Equal(prior(1)))
		g.Expect(b.result).To(gomega.Equal(prior(a.value)))
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(b.value)))
		w.Close()
		_, err = w.RemoveReturning(ctx, "k")
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
		match := filters.Greater(e.Identity[int32](), int32(10))
		u, err := c.NewUpdatingQueryCache(ctx, m, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer u.Close()
		g.Expect(u.PutReturningWithExpiry(ctx, "k", 15, 0)).To(gomega.Equal(result{}))
		g.Expect(u.RemoveReturning(ctx, "k")).To(gomega.Equal(result{}))
		g.Expect(u.PutReturningWithExpiry(ctx, "excluded", 4, 0)).To(gomega.Equal(prior(91)))
		p, err := c.NewProposedQueryCache(ctx, m, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer p.Close()
		_, err = p.PutReturningWithExpiry(ctx, "k", 10, 0)
		g.Expect(err).To(gomega.MatchError(c.ErrViewProposal))
		_, err = p.PutReturning(ctx, "k", 16)
		g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
		g.Expect(p.PutReturningWithExpiry(ctx, "k", 17, 0)).To(gomega.Equal(result{Applied: true}))
		g.Expect(p.PutReturningWithExpiry(ctx, "k", 18, 0)).To(gomega.Equal(prior(17)))
		g.Expect(p.RemoveReturning(ctx, "k")).To(gomega.Equal(prior(18)))
		g.Expect(m.ContainsKey(ctx, "k")).To(gomega.BeFalse())
	})
}
