/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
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
		if format == "json" && os.Getenv("GO_POF_TEST_JSON_NUMERIC") != "1" {
			_, err := coherence.Aggregate(ctx, m, a.LongSum(id))
			g.Expect(err).To(gomega.HaveOccurred())
			g.Expect(err.Error()).To(gomega.ContainSubstring("LongSum"))
			t.Log("actual published core lacks the seven numeric JSON aliases; server rejection and session reuse verified")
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
		if format == "pof" {
			checkDoubleMax(t, ctx, m)
		}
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
				// These live cases exercise cache behavior after channel readiness.
				// A v1 Init response may arrive before gRPC publishes Ready.
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
					coherence.WithFormat(format), coherence.WithReadyTimeout(5*time.Second))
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
	// Keep both JSON operands in the Java Long range: a small threshold
	// materializes as Integer and is not comparable to the stored Long.
	g.Expect(coherence.AggregateFilter(ctx, m, filters.Greater(id, wide-1), a.Priority(0, 0, 0, a.LongSum(id)))).To(gomega.HaveValue(gomega.Equal(2*wide + 1)))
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

// Only this historical Java class starts at the smallest positive double.
// Unknown builds must produce the mathematical result. See Coherence #256.
func checkDoubleMax(t *testing.T, ctx context.Context, m coherence.NamedMap[string, any]) {
	g := gomega.NewWithT(t)
	digest := os.Getenv("GO_POF_TEST_DOUBLE_MAX")
	historical := digest == "9f661802f44e00a690eeca49901399f2244e3ee7e21a38834408d423935a1d50"
	t.Logf("DoubleMax class %s, historical positive initializer %t", digest, historical)
	id := extractors.Identity[float64]()
	op := a.DoubleMax(id)
	g.Expect(m.Clear(ctx)).To(gomega.Succeed())
	g.Expect(coherence.Aggregate(ctx, m, op)).To(gomega.BeNil())
	negZero := math.Copysign(0, -1)
	for _, tc := range []struct{ left, right, want float64 }{
		{-7, -2.5, -2.5}, {0, 0, 0}, {negZero, negZero, negZero}, {negZero, 0, 0},
		{math.Inf(-1), math.Inf(-1), math.Inf(-1)}, {math.Inf(-1), math.Inf(1), math.Inf(1)},
		{math.NaN(), 1, math.NaN()},
	} {
		g.Expect(m.PutAll(ctx, map[string]any{"a": tc.left, "b": tc.right})).To(gomega.Succeed())
		got, err := coherence.Aggregate(ctx, m, op)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(got).NotTo(gomega.BeNil())
		want := tc.want
		if historical && want <= 0 {
			want = math.SmallestNonzeroFloat64
		}
		if math.IsNaN(want) {
			g.Expect(math.IsNaN(*got)).To(gomega.BeTrue())
		} else if math.Float64bits(*got) != math.Float64bits(want) {
			t.Fatalf("DoubleMax(%v,%v) = %v, want %v", tc.left, tc.right, *got, want)
		}
	}
	g.Expect(m.PutAll(ctx, map[string]any{"a": -2.5, "b": 1.0})).To(gomega.Succeed())
	groups, err := coherence.Aggregate(ctx, m, a.GroupBy(id, op))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	negative := -2.5
	if historical {
		negative = math.SmallestNonzeroFloat64
	}
	g.Expect(groups.Entries).To(gomega.ConsistOf(a.Entry[float64, float64]{Key: -2.5, Value: negative}, a.Entry[float64, float64]{Key: 1, Value: 1}))
}
