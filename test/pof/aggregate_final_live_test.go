/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

type encodedAggregate[R any] struct {
	a.Aggregator[R]
	data  []byte
	calls int
}

func (a *encodedAggregate[R]) MarshalJSON() ([]byte, error) { a.calls++; return a.data, nil }

func finalLiveControl[R any](t *testing.T, format string, op a.Aggregator[R]) a.Aggregator[R] {
	t.Helper()
	if format == "pof" {
		return op
	}
	data, err := json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	w := &encodedAggregate[R]{Aggregator: op, data: data}
	t.Cleanup(func() {
		if w.calls != 1 {
			t.Errorf("aggregate encoded %d times", w.calls)
		}
	})
	return w
}

func TestLiveFinalAggregates(t *testing.T) {
	runAggregationCases(t, "final-aggregates", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		id := e.Identity[int32]()
		pair := a.Priority(0, 0, 0, a.Composite(a.Count(), a.Min(id)))
		empty, err := c.AggregateKeys(ctx, m, []string{}, finalLiveControl(t, format, pair))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*empty).To(gomega.HaveLen(2))
		g.Expect((*empty)[0]).To(gomega.BeNumerically("==", 0))
		g.Expect((*empty)[1]).To(gomega.BeNil())
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(31), "null": nil})).To(gomega.Succeed())
		result, err := c.Aggregate(ctx, m, finalLiveControl(t, format, pair))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*result).To(gomega.HaveLen(2))
		g.Expect((*result)[0]).To(gomega.BeNumerically("==", 3))
		g.Expect((*result)[1]).To(gomega.BeNumerically("==", 7))
		keys := []string{"a", "missing"}
		projection := a.Reduce[string](id)
		selected, err := c.AggregateKeys(ctx, m, keys, finalLiveControl(t, format, projection))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(selected.Entries).To(gomega.Equal([]a.Entry[string, int32]{{Key: "a", Value: 7}}))
		null, err := c.AggregateKeys(ctx, m, []string{"null", "missing"}, finalLiveControl(t, format, a.Reduce[string](e.Identity[any]())))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(null.Entries).To(gomega.Equal([]a.Entry[string, any]{{Key: "null", Value: nil}}))
		twice, err := c.AggregateKeys(ctx, m, keys, finalLiveControl(t, format, a.Composite(projection, projection)))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*twice).To(gomega.HaveLen(2))
		grouped, err := c.Aggregate(ctx, m, finalLiveControl(t, format, a.GroupBy(e.Identity[any](), pair)))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(grouped.Entries).To(gomega.HaveLen(3))
		seenNull := false
		for _, row := range grouped.Entries {
			g.Expect(row.Value).To(gomega.HaveLen(2))
			g.Expect(row.Value[0]).To(gomega.BeNumerically("==", 1))
			if row.Key == nil {
				seenNull = true
				g.Expect(row.Value[1]).To(gomega.BeNil())
			} else {
				g.Expect(row.Value[1]).To(gomega.BeNumerically("==", row.Key))
			}
		}
		g.Expect(seenNull).To(gomega.BeTrue())
		g.Expect(c.Aggregate(ctx, m, finalLiveControl(t, format, a.TopValues(id, 2)))).To(gomega.HaveValue(gomega.Equal([]int32{31, 7})))
		g.Expect(c.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(3))))
	})
}
