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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveProcessorResults(t *testing.T) {
	runAggregationCases(t, "processor-results", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(31)})).To(gomega.Succeed())
		pair := p.Nop().AndThen(p.ConditionalPut(filters.Never(), int32(42)))
		g.Expect(c.Invoke[string, any, []any](ctx, m, "a", pair)).To(gomega.HaveValue(gomega.Equal([]any{true, nil})))
		skipped := pair.When(filters.Never())
		g.Expect(c.Invoke[string, any, any](ctx, m, "a", skipped)).To(gomega.BeNil())
		nested := p.Priority(0, 0, 0, p.Nop().AndThen(pair).AndThen(skipped))
		var child any = []any{true, nil}
		if format == "pof" {
			child = pof.ResultArray{true, nil}
		}
		want := []any{true, child, nil}
		g.Expect(c.Invoke[string, any, []any](ctx, m, "a", nested)).To(gomega.HaveValue(gomega.Equal(want)))
		keys := []string{"a", "b"}
		seen := make([]string, 0, 2)
		for row := range c.InvokeAllKeys[string, any, []any](ctx, m, keys, nested) {
			g.Expect(row.Err).NotTo(gomega.HaveOccurred())
			g.Expect(row.Value).To(gomega.Equal(want))
			seen = append(seen, row.Key)
		}
		g.Expect(seen).To(gomega.ConsistOf(keys))
		g.Expect(c.InvokeAllKeysBlind(ctx, m, keys, skipped)).To(gomega.Succeed())
		g.Expect(c.Invoke[string, any, bool](ctx, m, "a", p.Nop())).To(gomega.HaveValue(gomega.BeTrue()))
	})
}
