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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLivePropertyIndexes(t *testing.T) {
	runAggregationCases(t, "property-index", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		other, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer other.Close()
		source, err := c.GetNamedMap[string, string](other, peer.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.PutAll(ctx, map[string]any{"a": "red", "b": "tan", "c": "lime"})).To(gomega.Succeed())
		_, err = peer.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		v, err := c.NewContinuousQueryCache(ctx, source, filters.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer v.Close()
		length, err := c.IndexBy(ctx, v, func(_ context.Context, s *string) (*int32, error) {
			if s == nil {
				return nil, nil
			}
			n := int32(len(*s))
			return &n, nil
		}, 1024)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer length.Close()
		prefix, err := c.IndexBy(ctx, v, func(_ context.Context, s *string) (*string, error) {
			if s == nil || len(*s) == 0 {
				return nil, nil
			}
			first := (*s)[:1]
			return &first, nil
		}, 1024)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer prefix.Close()
		labels, err := c.IndexByJavaString(ctx, v, func(_ context.Context, s *string) (*string, error) {
			if s == nil {
				return nil, nil
			}
			label := "\ue000"
			if (*s)[0] == 'r' {
				label = "\U00010000"
			}
			return &label, nil
		}, 1024)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer labels.Close()
		three, four := int32(3), int32(4)
		cutoff := "\ue000"
		byLength := c.IndexRange(length, &three, &four, true, true)
		red := c.IndexRange(labels, nil, &cutoff, false, false)
		checkCompound := func() {
			expected, err := v.SelectOrdered(func(_ string, s *string) bool { return s != nil && (*s)[0] == 'r' && len(*s) >= 3 && len(*s) <= 4 }, func(a, b c.Entry[string, *string]) int { return len(*a.Value) - len(*b.Value) })
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(c.SelectIndexed(nil, byLength, red)).To(gomega.Equal(expected))
		}
		checkCompound()
		g.Expect(length.Keys(nil)).To(gomega.Equal([]string{"null"}))
		g.Expect(c.RangeKeys(length, &three, &four, true, false)).To(gomega.Equal([]string{"a", "b"}))
		match := func(_ string, s *string) bool { return s != nil && *s != "tan" }
		compare := func(a, b c.Entry[string, *string]) int { return len(*a.Value) - len(*b.Value) }
		check := func() {
			rows, err := v.SelectOrdered(match, compare)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(c.SelectRange(length, nil, nil, true, true, match)).To(gomega.Equal(rows))
		}
		check()
		_, err = peer.Put(ctx, "b", "rose")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = peer.Remove(ctx, "c")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		r := "r"
		g.Eventually(func() []string { keys, _ := prefix.Keys(&r); return keys }, "5s").Should(gomega.ConsistOf("a", "b"))
		g.Eventually(func() []string { keys, _ := length.Keys(&four); return keys }, "5s").Should(gomega.Equal([]string{"b"}))
		check()
		checkCompound()
		prefix.Close()
		g.Expect(length.Keys(&three)).To(gomega.Equal([]string{"a"}))
		v.Close()
		_, err = length.Keys(&three)
		g.Expect(err).To(gomega.HaveOccurred())
	})
}
