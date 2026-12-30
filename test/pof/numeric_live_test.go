/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveNumericAggregators(t *testing.T) {
	runAggregationCases(t, "numeric", func(t *testing.T, ctx context.Context, _ *coherence.Session, m coherence.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		word := extractors.Identity[string]()
		reverse := extractors.Inverse[string]()
		g.Expect(coherence.Aggregate(ctx, m, a.ComparableMin(word, reverse))).To(gomega.BeNil())
		g.Expect(m.PutAll(ctx, map[string]any{"a": "apple", "b": "pear"})).To(gomega.Succeed())
		g.Expect(coherence.Aggregate(ctx, m, a.ComparableMin(word, reverse))).To(gomega.HaveValue(gomega.Equal("pear")))
		g.Expect(coherence.Aggregate(ctx, m, a.ComparableMax(word, reverse))).To(gomega.HaveValue(gomega.Equal("apple")))
		id := extractors.Identity[int64]()
		if format == "json" {
			_, err := coherence.Aggregate(ctx, m, a.LongSum(id))
			g.Expect(err).To(gomega.MatchError(pof.ErrUnsupported))
			g.Expect(m.Size(ctx)).To(gomega.Equal(2))
			return
		}
		g.Expect(m.Clear(ctx)).To(gomega.Succeed())
		g.Expect(coherence.Aggregate(ctx, m, a.LongSum(id))).To(gomega.BeNil())
		_, err := m.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(coherence.Aggregate(ctx, m, a.DoubleAverage(id))).To(gomega.BeNil())
		g.Expect(coherence.Aggregate(ctx, m, a.LongMax(id))).To(gomega.BeNil())
		checkNumericResults(t, ctx, m)

	})
}

// Each case owns a fresh map and session so that failures and listener
// cleanup cannot affect other formats or services.
func runAggregationCases(t *testing.T, suite string, check func(*testing.T, context.Context, *coherence.Session, coherence.NamedMap[string, any], string, string)) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				g := gomega.NewWithT(t)
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				m, err := coherence.GetNamedMap[string, any](s, store+"-"+suite+"-"+uuid.NewString())
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				check(t, ctx, s, m, format, store)
			})
		}
	}
}

func checkNumericResults(t *testing.T, ctx context.Context, m coherence.NamedMap[string, any]) {
	g := gomega.NewWithT(t)
	id := extractors.Identity[int64]()
	const wide = int64(1 << 60)
	g.Expect(m.PutAll(ctx, map[string]any{"a": wide + 1, "b": wide, "c": -wide})).To(gomega.Succeed())
	g.Expect(coherence.AggregateKeys(ctx, m, []string{"a", "b"}, a.LongSum(id))).To(gomega.HaveValue(gomega.Equal(2*wide + 1)))
	g.Expect(coherence.AggregateFilter(ctx, m, filters.Greater(id, 0), a.Priority(0, 0, 0, a.LongSum(id)))).To(gomega.HaveValue(gomega.Equal(2*wide + 1)))
	g.Expect(coherence.Aggregate(ctx, m, a.LongMin(id))).To(gomega.HaveValue(gomega.Equal(-wide)))
	g.Expect(coherence.Aggregate(ctx, m, a.LongMax(id))).To(gomega.HaveValue(gomega.Equal(wide + 1)))
	g.Expect(coherence.Aggregate(ctx, m, a.Composite(a.LongSum(id), a.DoubleSum(id)))).To(gomega.HaveValue(gomega.Equal([]any{wide + 1, float64(wide)})))
	g.Expect(m.Clear(ctx)).To(gomega.Succeed())
	g.Expect(m.PutAll(ctx, map[string]any{"a": wide + 1, "b": wide + 1})).To(gomega.Succeed())
	g.Expect(coherence.Aggregate(ctx, m, a.GroupBy(id, a.LongSum(id)))).To(gomega.HaveField("Entries", []a.Entry[int64, int64]{{Key: wide + 1, Value: 2*wide + 2}}))
	g.Expect(m.PutAll(ctx, map[string]any{"a": int64(math.MaxInt64), "b": int32(1)})).To(gomega.Succeed())
	g.Expect(coherence.Aggregate(ctx, m, a.LongSum(id))).To(gomega.HaveValue(gomega.Equal(int64(math.MinInt64))))
	number := extractors.Identity[float64]()
	g.Expect(m.PutAll(ctx, map[string]any{"a": -2.5, "b": float32(1)})).To(gomega.Succeed())
	g.Expect(coherence.Aggregate(ctx, m, a.DoubleMin(number))).To(gomega.HaveValue(gomega.Equal(-2.5)))
	g.Expect(coherence.Aggregate(ctx, m, a.DoubleMax(number))).To(gomega.HaveValue(gomega.Equal(1.0)))
	g.Expect(coherence.Aggregate(ctx, m, a.DoubleSum(number))).To(gomega.HaveValue(gomega.Equal(-1.5)))
	g.Expect(coherence.Aggregate(ctx, m, a.DoubleAverage(number))).To(gomega.HaveValue(gomega.Equal(-0.75)))
	g.Expect(coherence.Aggregate(ctx, m, a.LongSum(number))).To(gomega.HaveValue(gomega.Equal(int64(-1))))
}
