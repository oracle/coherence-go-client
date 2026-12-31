/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveByteMembership(t *testing.T) {
	runAggregationCases(t, "byte-membership", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		if format == "json" {
			checkByteSet(t, ctx, m, byte(255))
			return
		}
		_, err := c.AggregateFilter(ctx, m, f.In(e.Identity[byte](), []byte{0}), a.Count())
		g.Expect(err).To(gomega.HaveOccurred())
		checkByteSet(t, ctx, m, int32(255))
	})
}
func checkByteSet[V byte | int32](t *testing.T, ctx context.Context, m c.NamedMap[string, any], high V) {
	t.Helper()
	g := gomega.NewWithT(t)
	id := e.Identity[V]()
	count := func(pred f.Filter, n int64) {
		t.Helper()
		g.Expect(c.AggregateFilter(ctx, m, pred, a.Count())).To(gomega.HaveValue(gomega.Equal(n)))
	}
	_, err := m.Put(ctx, "k", int32(255))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	count(f.In(id, nil), 0)
	count(f.All(f.Always(), f.In(id, []V{0, high})), 1)
	count(f.In(id, []V{0}), 0)
	_, err = m.Put(ctx, "k", []any{int32(0), int32(255)})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	count(f.ContainsAll(id), 1)
	count(f.ContainsAny(id), 0)
	count(f.ContainsAll(id, 0, high), 1)
	count(f.ContainsAny(id, high), 1)
	count(f.ContainsAll(id, 0, 1), 0)
}
