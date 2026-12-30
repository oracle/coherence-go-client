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
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

func TestLiveAggregateIdentity(t *testing.T) {
	runAggregationCases(t, "aggregate-identity", func(t *testing.T, ctx context.Context, _ *coherence.Session, m coherence.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "c", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = m.Put(ctx, "d", int32(0))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		id := extractors.Identity[int32]()
		invalidKey, err := coherence.Aggregate(ctx, m, a.GroupBy(id, a.Count()))
		g.Expect(err).To(gomega.HaveOccurred())
		g.Expect(invalidKey).To(gomega.BeNil())
		invalidSum, err := coherence.Aggregate(ctx, m, a.GroupBy(extractors.Key[string](), a.Sum(id)))
		g.Expect(err).To(gomega.HaveOccurred())
		g.Expect(invalidSum).To(gomega.BeNil())
		groups, err := coherence.Aggregate(ctx, m, a.GroupBy(extractors.Identity[any](), a.Count()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var zero any = int32(0)
		if format == "json" {
			zero = float64(0)
		}
		g.Expect(groups.Entries).To(gomega.ConsistOf([]a.Entry[any, int64]{{Key: nil, Value: 1}, {Key: zero, Value: 1}}))
		g.Expect(m.Clear(ctx)).To(gomega.Succeed())
		const n = int64(1 << 53)
		g.Expect(m.PutAll(ctx, map[string]any{"a": n, "b": n + 1})).To(gomega.Succeed())
		typed, err := coherence.Aggregate(ctx, m, a.Distinct(extractors.Identity[int64]()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*typed).To(gomega.ConsistOf(n, n+1))
		dynamic, err := coherence.Aggregate(ctx, m, a.Distinct(extractors.Identity[any]()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if format == "json" {
			g.Expect(*dynamic).To(gomega.ConsistOf(json.Number("9007199254740992"), json.Number("9007199254740993")))
		} else {
			g.Expect(*dynamic).To(gomega.ConsistOf(n, n+1))
		}
		g.Expect(coherence.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
	})
}
