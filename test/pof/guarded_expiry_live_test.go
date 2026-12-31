/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveGuardedExpiry(t *testing.T) {
	runAggregationCases(t, "ttl", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		checkNegotiated(t, s, format)
		m, err := c.GetNamedCache[string, int32](s, peer.Name(), c.WithExpiry(time.Minute))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		lifetime := func() int64 {
			t.Helper()
			fmt.Println("PEER lifetime", peer.Name(), "k")
			var expiry int64
			if _, err := fmt.Fscanln(os.Stdin, &expiry); err != nil {
				t.Fatal(err)
			}
			return expiry
		}
		_, err = peer.Put(ctx, "k", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		match := filters.Greater(e.Identity[int32](), int32(0))
		w, err := c.NewWritableQueryCache(ctx, m, filters.Equal(e.Key[string](), "k"))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		u, err := c.NewUpdatingQueryCache(ctx, m, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer u.Close()
		rows := []c.Entry[string, int32]{{Key: "k", Value: 7}, {Key: "outside", Value: 42}}
		for _, writer := range []*c.WritableQueryCache[string, int32]{w, u} {
			_, err = writer.Put(ctx, "k", 99)
			g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
			_, err = writer.PutAll(ctx, []c.Entry[string, int32]{{Key: "k", Value: 98}, {Key: "outside", Value: 42}})
			g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
			_, err = writer.PutReturning(ctx, "k", 97)
			g.Expect(err).To(gomega.MatchError(c.ErrGuardedExpiry))
			g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(int32(7))))
			g.Expect(writer.PutWithExpiry(ctx, "k", 12, 0)).To(gomega.BeTrue())
			g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(int32(12))))
			g.Expect(writer.PutAllWithExpiry(ctx, rows, 0)).To(gomega.Equal([]bool{true, false}))
			g.Expect(lifetime()).To(gomega.BeZero())
			g.Expect(peer.ContainsKey(ctx, "outside")).To(gomega.BeFalse())
		}
		p, err := c.NewProposedQueryCache(ctx, m, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer p.Close()
		g.Expect(p.Put(ctx, "k", 31)).To(gomega.BeTrue())
		g.Expect(lifetime()).To(gomega.BeNumerically(">", 0))
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(int32(31))))
	})
}
