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
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveRequiredExtractors(t *testing.T) {
	runAggregationCases(t, "required-extractors", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "a", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var missing e.ValueExtractor[any, int32]
		g.Expect(c.AddIndex(ctx, m, missing, true)).To(gomega.HaveOccurred())
		g.Expect(c.AddIndexWithComparator(ctx, m, missing, e.Safe[int32](true))).To(gomega.HaveOccurred())
		g.Expect(c.RemoveIndex(ctx, m, missing)).To(gomega.HaveOccurred())
		chain := p.ConditionalPut(filters.Always(), int32(42)).AndThen(p.ExtractWith(missing))
		_, err = c.Invoke[string, any, any](ctx, m, "a", chain)
		g.Expect(err).To(gomega.HaveOccurred())
		id := e.Identity[int32]()
		g.Expect(c.AddIndexWithComparator(ctx, m, id, nil)).To(gomega.Succeed())
		g.Expect(c.Invoke[string, any, int32](ctx, m, "a", p.ExtractWith(id))).To(gomega.HaveValue(gomega.Equal(int32(7))))
		g.Expect(c.RemoveIndex(ctx, m, id)).To(gomega.Succeed())
	})
}
