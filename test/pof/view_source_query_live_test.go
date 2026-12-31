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
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveViewQueries(t *testing.T) {
	runAggregationCases(t, "source-queries", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		reader, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(2), "b": int32(2), "c": int32(1), "n": nil, "out": int32(8)})).To(gomega.Succeed())
		allowed := []string{"a", "b", "c", "n"}
		s, err := c.NewContinuousKeySet(ctx, reader, filters.In(extractors.Key[string](), allowed))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		before := s.Status()
		allowed[0] = "out"
		var keys []string
		for k, e := range s.StreamKeysFromSource(ctx, filters.Greater(extractors.Identity[int32](), int32(1))) {
			g.Expect(e).NotTo(gomega.HaveOccurred())
			keys = append(keys, k)
		}
		g.Expect(keys).To(gomega.ConsistOf("a", "b"))
		var nulls int
		var values []int32
		for v, e := range s.StreamValuesFromSource(ctx, filters.Always()) {
			g.Expect(e).NotTo(gomega.HaveOccurred())
			if v == nil {
				nulls++
			} else {
				values = append(values, *v)
			}
		}
		g.Expect(nulls).To(gomega.Equal(1))
		g.Expect(values).To(gomega.ConsistOf(int32(2), int32(2), int32(1)))
		for row, e := range s.StreamEntriesFromSource(ctx, filters.Equal(extractors.Key[string](), "n")) {
			g.Expect(e).NotTo(gomega.HaveOccurred())
			g.Expect(row.Key).To(gomega.Equal("n"))
			g.Expect(row.Value).To(gomega.BeNil())
			nulls++
			break
		}
		g.Expect(nulls).To(gomega.Equal(2))
		if os.Getenv("GO_POF_TEST_SORTED") == "1" {
			checkSourceOrder(t, ctx, s)
		}
		g.Expect(s.Status().Bytes).To(gomega.Equal(before.Bytes))
		g.Expect(s.Snapshot()).To(gomega.ConsistOf("a", "b", "c", "n"))
		g.Expect(reader.Size(ctx)).To(gomega.Equal(5))
	})
}

func checkSourceOrder(t *testing.T, ctx context.Context, s *c.ContinuousKeySet[string, int32]) {
	t.Helper()
	g := gomega.NewWithT(t)
	cmp := c.OrderBy(extractors.Safe[int32](true))
	nonnull := filters.IsNotNil(extractors.Identity[int32]())
	var keys []string
	var entries, values []int32
	for row, err := range s.StreamEntriesFromSource(ctx, nonnull, cmp) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		keys = append(keys, row.Key)
		entries = append(entries, *row.Value)
	}
	for v, err := range s.StreamValuesFromSource(ctx, nonnull, cmp) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		values = append(values, *v)
	}
	g.Expect(keys).To(gomega.ConsistOf("a", "b", "c"))
	g.Expect(entries).To(gomega.Equal([]int32{1, 2, 2}))
	g.Expect(values).To(gomega.Equal(entries))
	t.Log("Verified ordered source queries including ties")
}
