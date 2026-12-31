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
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
)

func TestLiveLocalPredicates(t *testing.T) {
	runAggregationCases(t, "selection", func(t *testing.T, ctx context.Context, s *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		jsonPeer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat("json"))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer jsonPeer.Close()
		checkNegotiated(t, jsonPeer, "json")
		observer, err := c.GetNamedMap[string, int32](jsonPeer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		source, err := c.GetNamedCache[string, int32](s, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(source.PutAll(ctx, map[string]int32{"a": 7, "b": 31, "c": 7, "d": -1})).To(gomega.Succeed())
		_, err = m.Put(ctx, "n", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		view, err := c.NewContinuousQueryCache(ctx, source, f.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer view.Close()
		id := e.Identity[int32]()
		scope := f.Or(f.IsNil(id), f.BetweenWithBounds(id, 7, 31, true, false))
		rows, err := c.SelectLocal(view, scope, false)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(3))
		g.Expect([]string{rows[0].Key, rows[1].Key, rows[2].Key}).To(gomega.Equal([]string{"a", "c", "n"}))
		g.Expect(rows[2].Value).To(gomega.BeNil())
		for _, predicate := range []f.Filter{scope, f.NotEqual(id, 7), f.Xor(f.IsNil(id), f.In(id, []int32{-1, 31})), f.And(f.IsNotNil(id), f.Not(f.LessEqual(id, 7)))} {
			selected, err := c.SelectLocal(view, predicate, true)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			keys := make([]string, len(selected))
			for i, row := range selected {
				keys[i] = row.Key
			}
			g.Expect(indexcheck.CheckKeys(ctx, source, predicate, keys...)).To(gomega.Succeed())
		}

		projected, err := c.NewProjectedQueryCache(ctx, source, f.Always(), func(_ context.Context, n *int32) (*int64, error) {
			if n == nil {
				return nil, nil
			}
			v := int64(*n) + 1
			return &v, nil
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer projected.Close()
		same := f.Equal(e.Identity[int64](), 8)
		g.Expect(c.SelectLocal(projected, same, true)).To(gomega.HaveLen(2))
		_, err = c.SelectLocal(view, same, true)
		g.Expect(err).To(gomega.HaveOccurred())

		idx, err := view.Index(1024)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(idx.Keys(nil)).To(gomega.Equal([]string{"n"}))
		verify := func(state indexcheck.State) {
			t.Helper()
			g.Expect(indexcheck.Check(ctx, source, observer, f.Greater(id, 0), "", state, 5, "a", "b", "c")).To(gomega.Succeed())
		}
		verify(indexcheck.Absent)
		g.Expect(c.AddIndex(ctx, source, id, true)).To(gomega.Succeed())
		verify(indexcheck.Ordered)
		idx.Close()
		view.Close()
		_, err = c.SelectLocal(view, scope, true)
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
		verify(indexcheck.Ordered)
		g.Expect(c.RemoveIndex(ctx, source, id)).To(gomega.Succeed())
		verify(indexcheck.Absent)
		g.Expect(c.SelectLocal(projected, same, false)).To(gomega.HaveLen(2))
	})
}
