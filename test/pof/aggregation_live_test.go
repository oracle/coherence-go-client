/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"math/big"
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

func TestLiveAggregators(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) {
			g := gomega.NewWithT(t)
			m, err := coherence.GetNamedCache[any, any](s, store+"-aggregate-"+uuid.NewString())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
			replace := func(rows map[any]any) {
				t.Helper()
				g.Expect(m.Clear(ctx)).To(gomega.Succeed())
				g.Expect(m.PutAll(ctx, rows)).To(gomega.Succeed())
			}
			id := extractors.Identity[int64]()
			anyID := extractors.Identity[any]()
			comp := a.Composite(a.Count(), a.Sum(id))
			group := a.GroupBy(anyID, a.Count())
			reduce := a.Reduce[any](anyID)
			g.Expect(coherence.Aggregate(ctx, m, a.Min(id))).To(gomega.BeNil())
			g.Expect(coherence.Aggregate(ctx, m, a.Max(id))).To(gomega.BeNil())
			g.Expect(coherence.Aggregate(ctx, m, a.Sum(id))).To(gomega.BeNil())
			g.Expect(coherence.Aggregate(ctx, m, a.Average(id))).To(gomega.BeNil())
			g.Expect(coherence.Aggregate(ctx, m, a.Distinct(id))).To(gomega.HaveValue(gomega.BeEmpty()))
			g.Expect(coherence.Aggregate(ctx, m, a.TopValues(id, 2))).To(gomega.HaveValue(gomega.BeEmpty()))
			g.Expect(coherence.Aggregate(ctx, m, reduce)).To(gomega.HaveField("Entries", gomega.BeEmpty()))
			g.Expect(coherence.Aggregate(ctx, m, group)).To(gomega.HaveField("Entries", gomega.BeEmpty()))
			g.Expect(coherence.Aggregate(ctx, m, comp)).To(gomega.HaveValue(gomega.Equal([]any{int32(0), nil})))

			replace(map[any]any{"null": nil})
			g.Expect(coherence.Aggregate(ctx, m, group)).To(gomega.HaveField("Entries", []a.Entry[any, int64]{{Key: nil, Value: 1}}))
			g.Expect(coherence.Aggregate(ctx, m, reduce)).To(gomega.HaveField("Entries", []a.Entry[any, any]{{Key: "null", Value: nil}}))
			g.Expect(coherence.Aggregate(ctx, m, a.Distinct(id))).To(gomega.HaveValue(gomega.BeEmpty()))
			g.Expect(coherence.Aggregate(ctx, m, a.Sum(id))).To(gomega.BeNil())

			replace(map[any]any{"a": int64(1), "b": int64(2), "c": int64(2)})
			g.Expect(coherence.Aggregate(ctx, m, a.Min(id))).To(gomega.HaveValue(gomega.Equal(int64(1))))
			g.Expect(coherence.Aggregate(ctx, m, a.Max(id))).To(gomega.HaveValue(gomega.Equal(int64(2))))
			g.Expect(coherence.AggregateKeys(ctx, m, []any{"a", "b"}, a.Sum(id))).To(gomega.Equal(big.NewRat(3, 1)))
			g.Expect(coherence.Aggregate(ctx, m, a.Average(id))).To(gomega.Equal(big.NewRat(166666667, 100000000)))
			g.Expect(coherence.Aggregate(ctx, m, a.Distinct(id))).To(gomega.HaveValue(gomega.ConsistOf(int64(1), int64(2))))
			g.Expect(coherence.Aggregate(ctx, m, a.TopValues(id, 2))).To(gomega.HaveValue(gomega.Equal([]int64{2, 2})))
			g.Expect(coherence.Aggregate(ctx, m, reduce)).To(gomega.HaveField("Entries", gomega.ConsistOf([]a.Entry[any, any]{
				{Key: "a", Value: int64(1)}, {Key: "b", Value: int64(2)}, {Key: "c", Value: int64(2)}})))
			having := filters.Greater(extractors.Identity[int32](), 1)
			g.Expect(coherence.Aggregate(ctx, m, a.GroupByWhen(id, a.Count(), having))).To(gomega.HaveField("Entries", []a.Entry[int64, int64]{{Key: 2, Value: 2}}))
			g.Expect(coherence.AggregateFilter(ctx, m, filters.Greater(id, 1), a.Priority(0, 0, 0, a.Sum(id)))).To(gomega.Equal(big.NewRat(4, 1)))
			g.Expect(coherence.Aggregate(ctx, m, comp)).To(gomega.HaveValue(gomega.Equal([]any{int32(3), pof.Decimal{Unscaled: *big.NewInt(5)}})))

			eur := "EUR"
			replace(map[any]any{int32(1): account{Owner: "Ada", Balance: 42, Currency: &eur}, int64(1): account{Owner: "Bob", Balance: 10, Currency: &eur}})
			balance := extractors.Extract[int64]("balance")
			g.Expect(coherence.Aggregate(ctx, m, a.Reduce[any](extractors.Extract[string]("owner")))).To(gomega.HaveField("Entries", gomega.ConsistOf([]a.Entry[any, string]{{Key: int32(1), Value: "Ada"}, {Key: int64(1), Value: "Bob"}})))
			g.Expect(coherence.Aggregate(ctx, m, a.Reducer[any](extractors.Multi("owner,balance")))).To(gomega.HaveField("Entries", gomega.ConsistOf([]a.Entry[any, []any]{{Key: int32(1), Value: []any{"Ada", int64(42)}}, {Key: int64(1), Value: []any{"Bob", int64(10)}}})))
			g.Expect(coherence.Aggregate(ctx, m, a.TopN[int64, account](balance, true, 1))).To(gomega.HaveValue(gomega.ConsistOf(gomega.HaveField("Owner", "Bob"))))
			g.Expect(coherence.Aggregate(ctx, m, a.TopValues(balance, 2))).To(gomega.HaveValue(gomega.Equal([]int64{42, 10})))
			totals := a.GroupBy(extractors.Extract[string]("currency"), a.Composite(a.Count(), a.Sum(balance)))
			g.Expect(coherence.Aggregate(ctx, m, totals)).To(gomega.HaveField("Entries", []a.Entry[string, []any]{{Key: "EUR", Value: []any{int32(2), pof.Decimal{Unscaled: *big.NewInt(52)}}}}))

			// Java's ensureBigDecimal converts Long through doubleValue. Compare the
			// actual server sum independently of the exact Long maximum.
			replace(map[any]any{"a": int64(1<<60 + 1), "b": int64(1 << 60)})
			g.Expect(coherence.Aggregate(ctx, m, a.Max(id))).To(gomega.HaveValue(gomega.Equal(int64(1<<60 + 1))))
			g.Expect(coherence.Aggregate(ctx, m, a.Sum(id))).To(gomega.Equal(big.NewRat(1<<61, 1)))
		})
	}
}
