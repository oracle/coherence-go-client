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
)

func TestLiveLocalEntryFilters(t *testing.T) {
	runAggregationCases(t, "entry-filters", func(t *testing.T, ctx context.Context, s *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		if format == "pof" {
			// The projected record is local to the view. Storage sees only scalars.
			var err error
			s, err = c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format), c.WithPOFRegistry(processorRegistry(t)))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer s.Close()
			checkNegotiated(t, s, format)
		}
		source, err := c.GetNamedCache[string, int32](s, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(source.PutAll(ctx, map[string]int32{"a": 7, "b": 31, "c": 7, "d": -1, "x": 8})).To(gomega.Succeed())
		_, err = m.Put(ctx, "n", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		view, err := c.NewContinuousQueryCache(ctx, source, f.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer view.Close()
		id, key := e.Identity[int32](), e.Key[string]()
		allowed := f.In(key, []string{"a", "b", "c", "d", "n", "missing"})
		rows, err := c.SelectLocalEntries(view, f.And(allowed, f.Greater(id, 0)), id, true)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(3))
		g.Expect([]string{rows[0].Key, rows[1].Key, rows[2].Key}).To(gomega.Equal([]string{"a", "c", "b"}))
		idx, err := c.IndexBy(ctx, view, func(_ context.Context, n *int32) (*int32, error) { return n, nil }, 2048)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer idx.Close()
		residual, err := f.CompileLocalEntry[string, int32](allowed)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		lo := int32(0)
		g.Expect(c.SelectIndexed(residual, c.IndexRange(idx, &lo, nil, false, false))).To(gomega.Equal(rows))
		projected, err := c.NewProjectedQueryCache(ctx, source, f.Always(), func(_ context.Context, n *int32) (*processorItem, error) {
			if n == nil {
				return nil, nil
			}
			return &processorItem{Score: *n, Version: 1}, nil
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer projected.Close()
		score := e.Extract[int32]("Score")
		scope := f.All(allowed, f.Or(f.IsNil(score), f.Between(score, 7, 31)))
		records, err := c.SelectLocalEntries(projected, scope, score, false)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(records).To(gomega.HaveLen(4))
		g.Expect([]string{records[0].Key, records[1].Key, records[2].Key, records[3].Key}).To(gomega.Equal([]string{"b", "a", "c", "n"}))
		g.Expect(records[3].Value).To(gomega.BeNil())
		records[0].Value.Score = 0
		view.Close()
		_, err = c.SelectLocalEntries(view, allowed, key, true)
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
		g.Expect(c.SelectLocalEntries(projected, f.Equal(score, 31), key, true)).To(gomega.HaveLen(1))
	})
}
