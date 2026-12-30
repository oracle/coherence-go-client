/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"math/big"
	"testing"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveJSONAggregates(t *testing.T) {
	runAggregationCases(t, "aggregate-results", func(t *testing.T, ctx context.Context, s *coherence.Session, m coherence.NamedMap[string, any], format, store string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(2), "b": int32(3)})).To(gomega.Succeed())
		id := extractors.Identity[int32]()
		sum := a.Sum(id)
		g.Expect(coherence.Aggregate(ctx, m, a.Priority(0, 0, 0, sum))).To(gomega.Equal(big.NewRat(5, 1)))
		groups, err := coherence.Aggregate(ctx, m, a.GroupBy(id, sum))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(groups.Entries).To(gomega.ConsistOf(
			gomega.And(gomega.HaveField("Key", int32(2)), gomega.HaveField("Value", *big.NewRat(2, 1))),
			gomega.And(gomega.HaveField("Key", int32(3)), gomega.HaveField("Value", *big.NewRat(3, 1)))))
		pair, err := coherence.Aggregate(ctx, m, a.Composite(a.Count(), sum))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*pair).To(gomega.HaveLen(2))
		g.Expect((*pair)[0]).To(gomega.BeNumerically("==", 2))
		if format == "json" {
			g.Expect((*pair)[1]).To(gomega.Equal(*big.NewRat(5, 1)))
			g.Expect(coherence.Aggregate(ctx, m, a.Composite(a.Count(), a.Count()))).To(gomega.HaveValue(gomega.Equal([]any{2.0, 2.0})))
		} else {
			g.Expect((*pair)[1].(pof.Decimal).Rat()).To(gomega.Equal(*big.NewRat(5, 1)))
		}
		tuples, err := coherence.Aggregate(ctx, m, a.GroupByMulti(sum, extractors.Key[string](), id))
		if err != nil && format == "json" && store == "pof" && knownTupleError(s.GetProtocolVersion() == 0, err) {
			g.Expect(tuples).To(gomega.BeNil())
			g.Expect(coherence.Aggregate(ctx, m, sum)).To(gomega.Equal(big.NewRat(5, 1)))
			t.Log("Verified legacy tuple rejection and scalar reuse")
			return
		}
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var two, three any = int32(2), int32(3)
		if format == "json" {
			two, three = json.Number("2"), json.Number("3")
		}
		g.Expect(tuples.Entries).To(gomega.ConsistOf([]a.TupleGroup[big.Rat]{
			{Key: []any{"a", two}, Value: *big.NewRat(2, 1)},
			{Key: []any{"b", three}, Value: *big.NewRat(3, 1)},
		}))
	})
}
